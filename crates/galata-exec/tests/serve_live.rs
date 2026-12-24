//! galata-exec served against a real `nats-server` running the generated
//! table, and a stand-in venue (`execution-gateway`, tasks 6.5 to 6.7):
//! galata-markets publishes commands and halts; galata-exec clears what an
//! earlier run left, executes each command once, follows a halt, and keeps
//! it across a restart.
//!
//! ```text
//!   markets --exec.orders.hyperliquid.acct_s1--> galata-exec --> stand-in venue
//!   markets --KV_EXEC hyperliquid.acct_s1-----^
//! ```

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use galata_broker::streams::{self, EXEC_BUCKET, exec_orders_subject};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_EXEC, GALATA_EXEC_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX,
};
use galata_exec::accounts::Resolved;
use galata_exec::bus::{Serving, WalletCheck, serve};
use galata_exec::exec::{Assets, Exec};
use galata_exec::sign::{Address, ApiKey, Network};
use galata_exec::standin::Standin;
use galata_exec::venue::{Signer, now_ms};
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::{Command, Message, Place, SCHEMA, TimeInForce};
use galata_wire::{Account, Side, Ticker, Venue};
use support::{Broker, connect_with};

const SUB: &str = "0x2222222222222222222222222222222222222222";
const MASTER: &str = "0x1111111111111111111111111111111111111111";

async fn as_identity(broker: &Broker, identity: &str, inbox: &str) -> async_nats::Client {
    connect_with(
        broker,
        identity,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(inbox)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await
}

fn place(seq: u64) -> Message {
    Message {
        schema: SCHEMA,
        venue: Venue::new("hyperliquid").unwrap(),
        alias: Account::new("acct_s1").unwrap(),
        algo: "a1".into(),
        client: None,
        strategy: "s1".into(),
        // Fresh: one that waited past `COMMAND_STALE` adds no order.
        received_micros: (now_ms() * 1_000) as i64,
        command: Command::Place(Place {
            cloid: AlgoId {
                number: 7,
                run: 1,
                seq,
            }
            .to_cloid(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Bid,
            size: rust_decimal::Decimal::from_str("0.001").unwrap(),
            price: rust_decimal::Decimal::from_str("41000").unwrap(),
            time_in_force: TimeInForce::Alo,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: None,
        }),
    }
}

async fn publish(markets: &async_nats::Client, message: &Message, id: &str) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    async_nats::jetstream::new(markets.clone())
        .publish_with_headers(
            exec_orders_subject("hyperliquid", "acct_s1"),
            headers,
            serde_json::to_vec(message).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
}

async fn halt(markets: &async_nats::Client, on: bool) {
    async_nats::jetstream::new(markets.clone())
        .get_key_value(EXEC_BUCKET)
        .await
        .unwrap()
        .put(
            "hyperliquid.acct_s1",
            serde_json::to_vec(&serde_json::json!({"halted": on, "by": "operator"}))
                .unwrap()
                .into(),
        )
        .await
        .unwrap();
}

/// Serve until the returned sender is used.
async fn start(
    broker: &Broker,
    venue: &Standin,
    status: &std::path::Path,
) -> tokio::sync::oneshot::Sender<()> {
    start_through(broker, venue, venue.clone(), status, false).await
}

/// The same, reaching the stand-in `venue` through `through`: itself, or it
/// behind a meter.
async fn start_through<V: galata_exec::venue::Venue + Clone + 'static>(
    broker: &Broker,
    venue: &Standin,
    through: V,
    status: &std::path::Path,
    journal_placements: bool,
) -> tokio::sync::oneshot::Sender<()> {
    start_joinable(broker, venue, through, status, journal_placements)
        .await
        .0
}

async fn start_joinable<V: galata_exec::venue::Venue + Clone + 'static>(
    broker: &Broker,
    venue: &Standin,
    through: V,
    status: &std::path::Path,
    journal_placements: bool,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<()>,
) {
    let accounts = Resolved(BTreeMap::from([(
        "acct_s1".to_string(),
        Address::parse(SUB).unwrap(),
    )]));
    let assets = Assets::load(venue, &[]).await.unwrap();
    let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
    let agent = signer.address();
    venue.with(|s| {
        s.agents = vec![(
            agent.text(),
            "galata-exec".into(),
            now_ms() + 86_400_000 * 100,
        )]
    });
    let exec = Exec::new(
        "hyperliquid",
        through.clone(),
        signer,
        accounts,
        assets,
        0.9,
    );
    // The ledger's account stream is up, and its fills are not lost.
    std::fs::write(
        status.join("ledger-hyperliquid.json"),
        serde_json::to_vec(&serde_json::json!({"accounts": {"acct_s1": {
            "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}}))
        .unwrap(),
    )
    .unwrap();
    let client = as_identity(broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (venue, status) = (through, status.to_path_buf());
    let worker = tokio::spawn(async move {
        let result = serve(
            exec,
            &venue,
            client,
            Serving {
                venue: "hyperliquid".into(),
                aliases: vec!["acct_s1".into()],
                status,
                wallet: WalletCheck {
                    master: Address::parse(MASTER).unwrap(),
                    agent,
                    warn_days: 14,
                },
                books_from_ms: None,
                adopt_after_ms: 0,
                journal_placements,
            },
            async {
                let _ = stopped.await;
            },
        )
        .await;
        if let Err(e) = result {
            panic!("galata-exec stopped: {e}");
        }
    });
    (stop, worker)
}

/// Waits up to 15 s: a mismatch is stated once it has lasted `SETTLE_MS`,
/// at the next heartbeat.
async fn until(what: &str, ok: impl Fn() -> bool) {
    for _ in 0..300 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never: {what}");
}

fn placed(venue: &Standin) -> usize {
    venue.with(|s| {
        s.sent
            .iter()
            .filter(|b| b["action"]["type"] == "order")
            .count()
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn commands_run_once_a_halt_holds_across_a_restart_and_a_resume_lets_orders_through() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    venue.rest(SUB, None); // left by an earlier run

    let stop = start(&broker, &venue, status.path()).await;
    until("the start cancel", || venue.open_on(SUB).is_empty()).await;

    // Once, however often it arrives.
    publish(&markets, &place(1), "acct_s1:place:1").await;
    until("the placement", || placed(&venue) == 1).await;
    publish(&markets, &place(1), "acct_s1:place:1-retried-later").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(placed(&venue), 1, "a repeat is not sent");

    // A halt cancels everything and holds new orders back.
    halt(&markets, true).await;
    until("the halt's cancel", || venue.open_on(SUB).is_empty()).await;
    publish(&markets, &place(2), "acct_s1:place:2").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(placed(&venue), 1, "halted: not sent");

    // Across a restart.
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stop = start(&broker, &venue, status.path()).await;
    publish(&markets, &place(3), "acct_s1:place:3").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(placed(&venue), 1, "still halted after the restart");

    // Resumed.
    halt(&markets, false).await;
    publish(&markets, &place(4), "acct_s1:place:4").await;
    until("the placement after the resume", || placed(&venue) == 2).await;

    // The heartbeat the guard reads.
    let beat = galata_exec::run::heartbeat(status.path(), "hyperliquid").expect("a heartbeat");
    assert!(now_ms() - beat < 10_000);
    let _ = stop.send(());
}

/// **A queue left by an earlier run is worked off at once, placing nothing**
/// (`execution-gateway`, "Nothing from before a start is sent"): what the
/// account received while galata-exec was down is not executed when it
/// starts, the placements each refused on the strategy's window, and what it
/// receives from then on is.
#[tokio::test(flavor = "multi_thread")]
async fn a_queue_from_before_the_start_is_worked_off_placing_nothing() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();

    // An earlier run placed one order, and stopped.
    let stop = start(&broker, &venue, status.path()).await;
    until("the earlier run serving", || {
        galata_exec::run::heartbeat(status.path(), "hyperliquid").is_some()
    })
    .await;
    publish(&markets, &place(1), "acct_s1:place:1").await;
    until("the earlier run's placement", || placed(&venue) == 1).await;
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(300)).await;

    // While it was down: more placements than one delivery hands over, the
    // order's cancel, and a cancel of everything.
    for seq in 2..=251 {
        publish(&markets, &place(seq), &format!("acct_s1:place:{seq}")).await;
    }
    let Command::Place(resting) = place(1).command else {
        unreachable!()
    };
    let mut cancel = place(1);
    cancel.command = Command::Cancel {
        cloid: resting.cloid.clone(),
        ticker: resting.ticker.clone(),
        dex: None,
    };
    publish(&markets, &cancel, "acct_s1:cancel:1").await;
    let mut all = place(1);
    all.command = Command::CancelStrategy;
    publish(&markets, &all, "acct_s1:cancel-all:1").await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    let stop = start(&broker, &venue, status.path()).await;
    until("the start cancel", || venue.open_on(SUB).is_empty()).await;
    until_async("the refusal on the strategy's window", || async {
        newest(&broker, "s1", "refusals").await.is_some_and(|r| {
            r["by"] == "exec"
                && r["reason"]
                    .as_str()
                    .is_some_and(|w| w.contains("before galata-exec started"))
        })
    })
    .await;

    // What it receives now is placed, behind the whole queue: so the queue
    // is worked off, and none of it was sent.
    publish(&markets, &place(300), "acct_s1:place:300").await;
    until("the placement after the queue", || placed(&venue) == 2).await;
    let cancels_by_id = venue.with(|s| {
        s.sent
            .iter()
            .filter(|b| b["action"]["type"] == "cancelByCloid")
            .count()
    });
    assert_eq!(
        cancels_by_id, 0,
        "a cancel from before the start asks the venue nothing"
    );
    let _ = stop.send(());
}

/// **A spent budget does not hold the loop** (`execution-gateway`, "Its
/// share of the venue budget is declared", "A part of the share is kept for
/// cancels"): with every routine request refused for the budget a placement
/// is refused within seconds, the heartbeat goes on, and a cancel of
/// everything still reads the open orders and cancels them.
#[tokio::test(flavor = "multi_thread")]
async fn a_spent_budget_refuses_a_placement_at_once_and_still_cancels() {
    use galata_exec::run::{BUDGET_SPENT, Metered};
    use galata_exec::venue::Venue as _;

    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    let metered = Metered::new(venue.clone(), 1.0);

    let stop = start_through(&broker, &venue, metered.clone(), status.path(), false).await;
    until("serving", || {
        galata_exec::run::heartbeat(status.path(), "hyperliquid").is_some()
    })
    .await;
    publish(&markets, &place(1), "acct_s1:place:1").await;
    until("the placement", || placed(&venue) == 1).await;

    // Something else spends the routine part of the share.
    // To the last unit: heavy reads, light ones, then an action the venue
    // does not know, which weighs what a placement does.
    for read in ["userFillsByTime", "orderStatus"] {
        while metered
            .info(serde_json::json!({"type": read}))
            .await
            .is_ok()
        {}
    }
    while metered
        .exchange(serde_json::json!({"action": {"type": "noop"}}))
        .await
        .is_ok()
    {}

    let asked = std::time::Instant::now();
    publish(&markets, &place(2), "acct_s1:place:2").await;
    until_async("the refusal for the budget", || async {
        newest(&broker, "s1", "refusals").await.is_some_and(|r| {
            r["reason"]
                .as_str()
                .is_some_and(|w| w.contains(BUDGET_SPENT))
        })
    })
    .await;
    assert!(
        asked.elapsed() < Duration::from_secs(4),
        "it did not wait for the minute"
    );
    assert_eq!(placed(&venue), 1, "nothing was sent for it");

    let mut all = place(3);
    all.command = Command::CancelStrategy;
    publish(&markets, &all, "acct_s1:cancel-all:1").await;
    until("the cancel of everything", || venue.open_on(SUB).is_empty()).await;

    let beat = galata_exec::run::heartbeat(status.path(), "hyperliquid").expect("a heartbeat");
    assert!(now_ms() - beat < 10_000, "the loop went on throughout");
    let _ = stop.send(());
}

// ---- the strategy window (task 7) --------------------------------------------------

/// The ledger publishing one of `acct_s1`'s messages.
async fn ledger(broker: &Broker, event: galata_wire::Event) {
    let js = async_nats::jetstream::new(support::connect(broker, support::TEST_LEDGER).await);
    let at = (now_ms() * 1_000) as i64;
    let envelope = galata_wire::Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        Account::new("acct_s1").unwrap(),
        Some(at),
        at,
        event,
    );
    let subject = format!("accounts.hyperliquid.acct_s1.{}", envelope.kind().as_str());
    js.publish(subject, galata_broker::encode(&envelope).unwrap().into())
        .await
        .unwrap()
        .await
        .expect("stored");
}

fn fill_event(order: &str, trade: &str, side: &str, size: &str) -> galata_wire::Event {
    galata_wire::Event::Fill(
        serde_json::from_value(serde_json::json!({
            "market": "BTC", "side": side, "price": "41000", "size": size,
            "fee": "0", "fee_token": "USDC", "order_id": order, "trade_id": trade,
        }))
        .unwrap(),
    )
}

fn order_event(order: &str, cloid: &str) -> galata_wire::Event {
    galata_wire::Event::OrderUpdate(
        serde_json::from_value(serde_json::json!({
            "market": "BTC", "side": "bid", "order_id": order, "client_id": cloid,
            "order_type": "Limit", "status": "filled",
        }))
        .unwrap(),
    )
}

fn positions_event(size: &str) -> galata_wire::Event {
    let position: galata_wire::Position =
        serde_json::from_value(serde_json::json!({"ticker": "BTC", "size": size})).unwrap();
    galata_wire::Event::StateSet(
        galata_wire::StateSet::of(
            galata_wire::Kind::Positions,
            vec![galata_wire::Event::Position(position)],
        )
        .unwrap(),
    )
}

/// The newest message on a strategy window subject, as an algo reads it.
async fn newest(broker: &Broker, strategy: &str, kind: &str) -> Option<serde_json::Value> {
    let algos = as_identity(
        broker,
        galata_broker::GALATA_ALGOS,
        galata_broker::GALATA_ALGOS_INBOX,
    )
    .await;
    let message = async_nats::jetstream::new(algos)
        .get_stream(streams::STRATEGY_WINDOW_STREAM)
        .await
        .ok()?
        .get_last_raw_message_by_subject(&streams::strategy_subject(
            "hyperliquid",
            "acct_s1",
            strategy,
            kind,
        ))
        .await
        .ok()?;
    serde_json::from_slice(&message.payload).ok()
}

async fn record(markets: &async_nats::Client, name: &str, strategy: &str, number: u16) {
    async_nats::jetstream::new(markets.clone())
        .get_key_value(streams::ALGOS_BUCKET)
        .await
        .unwrap()
        .put(
            name,
            serde_json::to_vec(&serde_json::json!({
                "strategy": strategy, "venue": "hyperliquid", "alias": "acct_s1",
                "number": number, "enabled": true,
                "limits": {"order_usd": "1000000", "instrument_usd": "1000000",
                           "gross_usd": "1000000"},
            }))
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
}

async fn until_async<F, Fut>(what: &str, ok: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..100 {
        if ok().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never: {what}");
}

#[tokio::test(flavor = "multi_thread")]
async fn each_strategy_sees_its_own_book_and_a_hand_fill_mismatches_its_coin() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    record(&markets, "a2", "s2", 8).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    // s1 bought 2 before this run: the venue's history holds it.
    let s1_cloid = AlgoId {
        number: 7,
        run: 1,
        seq: 1,
    }
    .to_cloid();
    venue.with(|s| {
        s.fills.insert(
            SUB.into(),
            vec![
                serde_json::json!({"coin": "BTC", "side": "B", "sz": "2", "px": "40000",
                "oid": 501, "cloid": s1_cloid, "tid": 9001, "time": 5, "fee": "0"}),
            ],
        )
    });
    let stop = start(&broker, &venue, status.path()).await;
    until_async("s1's rebuilt position", || async {
        newest(&broker, "s1", "positions")
            .await
            .is_some_and(|p| p["positions"][0]["size"] == "2")
    })
    .await;

    // s2 sells 1.5, through the account window: its order names its algo.
    let s2_cloid = AlgoId {
        number: 8,
        run: 1,
        seq: 1,
    }
    .to_cloid();
    ledger(&broker, order_event("502", &s2_cloid)).await;
    ledger(&broker, fill_event("502", "9002", "ask", "1.5")).await;
    until_async("s2's own fill and position", || async {
        newest(&broker, "s2", "positions")
            .await
            .is_some_and(|p| p["positions"][0]["size"] == "-1.5")
    })
    .await;
    assert_eq!(
        newest(&broker, "s2", "fills").await.unwrap()["trade_id"],
        "9002"
    );
    assert_eq!(
        newest(&broker, "s1", "positions").await.unwrap()["positions"][0]["size"],
        "2",
        "s1 does not see s2's fill"
    );

    // The account's open orders, as the ledger's complete set: each
    // strategy is handed its own.
    let s1_open = AlgoId {
        number: 7,
        run: 1,
        seq: 2,
    }
    .to_cloid();
    let open: galata_wire::Order = serde_json::from_value(serde_json::json!({
        "market": "BTC", "side": "bid", "order_id": "601", "client_id": s1_open,
        "order_type": "Limit", "remaining": "0.5", "limit_price": "39000",
    }))
    .unwrap();
    ledger(
        &broker,
        galata_wire::Event::StateSet(
            galata_wire::StateSet::of(
                galata_wire::Kind::Orders,
                vec![galata_wire::Event::Order(open)],
            )
            .unwrap(),
        ),
    )
    .await;
    until_async("s1's open order", || async {
        newest(&broker, "s1", "open_orders")
            .await
            .is_some_and(|o| o["orders"][0]["cloid"] == s1_open.as_str())
    })
    .await;
    assert_eq!(
        newest(&broker, "s2", "open_orders").await.unwrap()["orders"],
        serde_json::json!([]),
        "s2 holds none"
    );

    // The venue holds their sum: nothing mismatched.
    ledger(&broker, positions_event("0.5")).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let report = || -> serde_json::Value {
        serde_json::from_slice(&std::fs::read(status.path().join("exec-hyperliquid.json")).unwrap())
            .unwrap()
    };
    until("the report", || {
        report()["accounts"]["acct_s1"]["window_rebuilt"] == true
    })
    .await;
    assert_eq!(
        report()["accounts"]["acct_s1"]["mismatched"],
        serde_json::json!([])
    );

    // A hand order fills 0.1: the venue states it with no client id, so it
    // is no algo's, and BTC no longer sums.
    let hand = venue.rest(SUB, None).to_string();
    ledger(&broker, fill_event(&hand, "9003", "bid", "0.1")).await;
    ledger(&broker, positions_event("0.6")).await;
    until("the mismatch", || {
        report()["accounts"]["acct_s1"]["mismatched"] == serde_json::json!(["BTC"])
    })
    .await;
    assert!(report()["accounts"]["acct_s1"]["no_algo_fills"]["BTC"].is_u64());

    // A command refused before signing reaches its strategy's refusals.
    halt(&markets, true).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut refused = place(5);
    refused.strategy = "s1".into();
    publish(&markets, &refused, "acct_s1:place:5").await;
    until_async("s1's refusal", || async {
        newest(&broker, "s1", "refusals")
            .await
            .is_some_and(|r| r["by"] == "exec" && r["reason"].as_str().unwrap().contains("halted"))
    })
    .await;
    let _ = stop.send(());
}

/// `reattribute-unanswered-algo-fills`: an algo's fill is its own whether
/// its order ever rested or not, and whether the venue answers or not.
#[tokio::test(flavor = "multi_thread")]
async fn an_algos_fill_reaches_it_with_the_venue_silent_at_once_or_late() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    let stop = start(&broker, &venue, status.path()).await;
    let report = || -> serde_json::Value {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    };
    until("the report", || {
        report()["accounts"]["acct_s1"]["window_rebuilt"] == true
    })
    .await;

    // An order priced through the touch: the venue answers its placement as
    // filled, and it is never open. From here the venue says nothing of
    // whose any order is.
    venue.with(|s| s.filling = true);
    publish(&markets, &place(1), "acct_s1:place:1").await;
    until("the placement", || {
        venue.with(|s| s.filled.contains_key(SUB))
    })
    .await;
    let oid = venue.with(|s| s.filled[SUB][0].oid).to_string();
    venue.with(|s| s.silent.push("orderStatus".into()));
    ledger(&broker, fill_event(&oid, "9101", "bid", "0.001")).await;
    until_async("the fill of an order placed here", || async {
        newest(&broker, "s1", "fills")
            .await
            .is_some_and(|f| f["trade_id"] == "9101")
    })
    .await;
    assert_eq!(
        newest(&broker, "s1", "positions").await.unwrap()["positions"][0]["size"],
        "0.001"
    );
    assert!(report()["accounts"]["acct_s1"]["no_algo_fills"]["BTC"].is_null());
    assert!(report()["accounts"]["acct_s1"]["undetermined"].is_null());

    // An order galata-exec does not know, with the venue still silent:
    // undetermined, stated as such and not as no algo's, and kept from s1.
    ledger(&broker, fill_event("888", "9102", "bid", "0.002")).await;
    until("the undetermined fill", || {
        report()["accounts"]["acct_s1"]["undetermined"]["BTC"].is_u64()
    })
    .await;
    assert!(report()["accounts"]["acct_s1"]["no_algo_fills"]["BTC"].is_null());
    assert_eq!(
        newest(&broker, "s1", "fills").await.unwrap()["trade_id"],
        "9101"
    );

    // An order update names it as s1's: the fill moves to s1, once.
    let late = AlgoId {
        number: 7,
        run: 1,
        seq: 2,
    }
    .to_cloid();
    ledger(&broker, order_event("888", &late)).await;
    until_async("the fill moved to its algo", || async {
        newest(&broker, "s1", "fills")
            .await
            .is_some_and(|f| f["trade_id"] == "9102" && f["cloid"] == late.as_str())
    })
    .await;
    until_async("s1's position with it", || async {
        newest(&broker, "s1", "positions")
            .await
            .is_some_and(|p| p["positions"][0]["size"] == "0.003")
    })
    .await;
    until("the report without it", || {
        report()["accounts"]["acct_s1"]["undetermined"].is_null()
    })
    .await;
    assert!(report()["accounts"]["acct_s1"]["no_algo_fills"]["BTC"].is_null());
    assert_eq!(
        placed(&venue),
        1,
        "one order sent in all: no move sends one"
    );
    let _ = stop.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_rejects_a_stale_writer() {
    use galata_exec::checkpoint::Checkpoint;
    use galata_exec_core::recovery::Snapshot;

    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let bucket = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let m = place(1);
    let key = Checkpoint::new(&bucket, m.venue.clone(), m.alias.clone());
    let mut state = Snapshot::new(m.venue, m.alias, 1_u64);
    let revision = key.commit(0, &state).await.unwrap();
    state.managed = 2;
    let next = key.commit(revision, &state).await.unwrap();
    state.managed = 3;
    assert!(key.commit(revision, &state).await.is_err());
    let (actual, restored) = key.read::<u64>().await.unwrap().unwrap();
    assert_eq!((actual, restored.managed), (next, 2));

    use galata_exec_core::{Child, Effect, Event, Operation, recovery::Inventory};
    use galata_wire::execution::{Mode, Owner, Permission, Scoped};
    let mut view = Inventory {
        venue: restored.venue.clone(),
        alias: restored.alias.clone(),
        positions: BTreeMap::new(),
        open: Default::default(),
        managed: 3_u64,
    };
    assert!(
        key.handover(actual, &view).await.is_err(),
        "protection changed"
    );
    view.managed = 2;
    let (claim, mut snapshot) = key.handover(actual, &view).await.unwrap();
    assert!(key.commit(actual, &restored).await.is_err());
    let child = Child::new(
        Scoped {
            venue: view.venue.clone(),
            alias: view.alias.clone(),
            ticker: Ticker::new("BTC").unwrap(),
            owner: Owner::Strategy("s1".into()),
            intent_id: "entry".into(),
            logical_id: "logical".into(),
            permission: Permission::NativeOnly,
            value: 1.into(),
        },
        "child".into(),
        "client".into(),
        Mode::Native,
    )
    .unwrap();
    snapshot.reserve(child).unwrap();
    let (staged, effect) = key
        .transition(
            (claim, snapshot),
            "child",
            1,
            Event::Request(1, Operation::Place),
        )
        .await
        .unwrap();
    assert!(matches!(effect, Effect::Send(..)));
    // Crash after write but before observing any response. Never replay the send.
    assert!(key.handover(staged.0, &view).await.is_err());
    let (lost, effect) = key
        .transition(staged, "child", 2, Event::Lost(1))
        .await
        .unwrap();
    assert_eq!(effect, Effect::Reconcile);
    assert!(key.handover(lost.0, &view).await.is_err());
    use galata_exec_core::recovery::{Fact, Observation};
    use galata_wire::Num as Decimal;
    let evidence = |fact| Observation {
        venue: view.venue.clone(),
        alias: view.alias.clone(),
        ticker: Ticker::new("BTC").unwrap(),
        client: "client".into(),
        order: "venue".into(),
        at: 3,
        fact,
    };
    let placed = || evidence(Fact::Placed(1));
    let trade = || evidence(Fact::Trade("trade".into(), Side::Ask, Decimal::new(4, 1)));
    // An absent order alone cannot establish cancellation.
    assert!(key.recover(lost.clone(), &view, [placed()]).await.is_err());
    view.open.insert(("client".into(), "venue".into()));
    assert!(
        key.recover(lost.clone(), &view, [placed(), trade()])
            .await
            .is_err()
    );
    assert_eq!(key.read::<u64>().await.unwrap().unwrap().0, lost.0);
    view.positions.insert("BTC".into(), Decimal::new(-4, 1));
    let (rev, recovered) = key
        .recover(lost.clone(), &view, [placed(), trade(), trade()])
        .await
        .unwrap();
    assert_eq!(
        recovered.child("child").unwrap().report().value.filled,
        Decimal::new(4, 1)
    );
    assert!(key.commit(lost.0, &lost.1).await.is_err());
    let restart = Checkpoint::new(&bucket, view.venue.clone(), view.alias.clone());
    assert!(
        restart
            .recover(lost, &view, [placed(), trade()])
            .await
            .is_err()
    );
    let previous = restart.read::<u64>().await.unwrap().unwrap();
    let mut foreign = trade();
    foreign.alias = Account::new("other").unwrap();
    assert!(
        restart
            .recover(previous.clone(), &view, [foreign])
            .await
            .is_err()
    );
    let mut conflict = trade();
    conflict.order = "other".into();
    assert!(
        restart
            .recover(previous.clone(), &view, [conflict])
            .await
            .is_err()
    );
    assert!(
        restart
            .recover(
                previous.clone(),
                &view,
                [evidence(Fact::Trade(
                    "trade".into(),
                    Side::Bid,
                    Decimal::new(4, 1)
                ))]
            )
            .await
            .is_err()
    );
    view.open.clear();
    assert!(restart.handover(rev, &view).await.is_err());
    view.managed = 3;
    assert!(
        restart
            .recover(previous.clone(), &view, [evidence(Fact::Cancelled)])
            .await
            .is_err()
    );
    assert_eq!(restart.read::<u64>().await.unwrap().unwrap().0, rev);
    view.managed = 2;
    let (reconciled, restored) = restart
        .recover(previous, &view, [trade(), evidence(Fact::Cancelled)])
        .await
        .unwrap();
    assert_eq!(
        restored.child("child").unwrap().report().value.state,
        galata_wire::execution::State::Cancelled
    );
    assert!(restart.handover(reconciled, &view).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn durable_placements_survive_restart_and_store_failure_does_not_hold_a_cancel() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = |n| {
        format!(
            "v1.hyperliquid.acct_s1.{}",
            place(n).command.cloid().unwrap()
        )
    };
    let venue = Standin::default();
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until("worker started", || {
        galata_exec::run::heartbeat(status.path(), "hyperliquid").is_some()
    })
    .await;
    publish(&markets, &place(1), "journal-first").await;
    until_async("completed placement", || async {
        kv.get(key(1)).await.unwrap().is_some_and(|bytes| {
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["body"]["state"] == "sent"
        })
    })
    .await;
    assert_eq!(placed(&venue), 1);
    let record: serde_json::Value =
        serde_json::from_slice(&kv.get(key(1)).await.unwrap().unwrap()).unwrap();
    assert_eq!(
        record["body"]["mappings"][0][0],
        venue.open_on(SUB)[0].oid.to_string()
    );
    assert_eq!(
        record["body"]["mappings"][0][1],
        place(1).command.cloid().unwrap()
    );
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    // A crash after claiming an order or a lost placement response must
    // never authorize a resend, even when startup cancellation finds nothing.
    for (n, state) in [(2, "pending"), (3, "unknown")] {
        let value = serde_json::json!({"protocol":"1","body":{"command":place(n),"state":state}});
        kv.update(key(n), serde_json::to_vec(&value).unwrap().into(), 0)
            .await
            .unwrap();
    }
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until("replacement started", || {
        galata_exec::run::heartbeat(status.path(), "hyperliquid").is_some()
    })
    .await;
    for n in 1..=4 {
        publish(&markets, &place(n), &format!("journal-retry-{n}")).await;
    }
    until_async("fresh order after duplicates", || async {
        kv.get(key(4)).await.unwrap().is_some_and(|bytes| {
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["body"]["state"] == "sent"
        })
    })
    .await;
    assert_eq!(placed(&venue), 2);
    assert_eq!(venue.open_on(SUB).len(), 1);

    let update = newest(&broker, "s1", "order_updates").await.unwrap();
    assert_eq!(update["status"], "unknown");
    assert_eq!(update["cloid"], place(3).command.cloid().unwrap());
    assert!(newest(&broker, "s2", "order_updates").await.is_none());
    // Make the disposable bucket refuse new writes without breaking reads.
    let mut config = streams::table()
        .into_iter()
        .find(|s| s.name == streams::PLACEMENTS_STREAM)
        .unwrap()
        .config();
    config.max_bytes = 1;
    async_nats::jetstream::new(admin)
        .update_stream(config)
        .await
        .unwrap();
    publish(&markets, &place(5), "journal-unavailable").await;
    let mut cancel = place(6);
    cancel.command = Command::CancelStrategy;
    publish(&markets, &cancel, "journal-cancel").await;
    until("cancel while journal is full", || {
        venue.open_on(SUB).is_empty()
    })
    .await;
    assert_eq!(placed(&venue), 2);
    assert!(kv.get(key(5)).await.unwrap().is_none());
    assert!(kv.get(key(1)).await.unwrap().is_some());
    let _ = stop.send(());
}

/// A refused placement stays refused, and a record that names another
/// command is never sent: neither is signed at a later delivery.
#[tokio::test(flavor = "multi_thread")]
async fn a_refused_or_conflicting_journal_record_is_never_sent() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = |n| {
        format!(
            "v1.hyperliquid.acct_s1.{}",
            place(n).command.cloid().unwrap()
        )
    };
    let mut other = place(3);
    other.strategy = "s2".into();
    for (n, command, state) in [
        (1, place(1), "refused"),
        (2, place(2), "venue_refused"),
        (3, other, "sent"),
    ] {
        let value = serde_json::json!({"protocol":"1","body":{"command":command,"state":state}});
        kv.update(key(n), serde_json::to_vec(&value).unwrap().into(), 0)
            .await
            .unwrap();
    }
    let venue = Standin::default();
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until("worker started", || {
        galata_exec::run::heartbeat(status.path(), "hyperliquid").is_some()
    })
    .await;
    for (n, by, reason) in [
        (1, "exec", "previously refused by executor"),
        (2, "venue", "previously refused by venue"),
    ] {
        publish(&markets, &place(n), &format!("journal-refused-{n}")).await;
        until_async("refusal repeated", || async {
            newest(&broker, "s1", "refusals")
                .await
                .is_some_and(|r| r["cloid"] == place(n).command.cloid().unwrap())
        })
        .await;
        let refusal = newest(&broker, "s1", "refusals").await.unwrap();
        assert_eq!(refusal["by"], by);
        assert_eq!(refusal["reason"], reason);
    }
    publish(&markets, &place(3), "journal-conflict").await;
    until_async("conflict reported unknown", || async {
        newest(&broker, "s1", "order_updates")
            .await
            .is_some_and(|u| u["cloid"] == place(3).command.cloid().unwrap())
    })
    .await;
    assert_eq!(
        newest(&broker, "s1", "order_updates").await.unwrap()["status"],
        "unknown"
    );
    publish(&markets, &place(4), "journal-fresh").await;
    until_async("fresh placement sent", || async {
        kv.get(key(4)).await.unwrap().is_some_and(|bytes| {
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["body"]["state"] == "sent"
        })
    })
    .await;
    assert_eq!(placed(&venue), 1);
    for (n, state) in [(1, "refused"), (2, "venue_refused"), (3, "sent")] {
        let record: serde_json::Value =
            serde_json::from_slice(&kv.get(key(n)).await.unwrap().unwrap()).unwrap();
        assert_eq!(record["body"]["state"], state);
    }
    let _ = stop.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_replays_verified_history_and_keeps_cancels_available_on_drift() {
    use galata_exec::checkpoint::Checkpoint;
    use galata_exec_core::{Child, Event, Operation, recovery::Snapshot};
    use galata_wire::execution::{Mode, Owner, Permission, Scoped};
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let m = place(1);
    let client = m.command.cloid().unwrap().to_string();
    let key = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    let mut state = Snapshot::new(m.venue.clone(), m.alias.clone(), ());
    state
        .reserve(
            Child::new(
                Scoped {
                    venue: m.venue,
                    alias: m.alias,
                    ticker: Ticker::new("BTC").unwrap(),
                    owner: Owner::Strategy("s1".into()),
                    intent_id: "entry".into(),
                    logical_id: "entry".into(),
                    permission: Permission::NativeOnly,
                    value: 1.into(),
                },
                "child".into(),
                client.clone(),
                Mode::Native,
            )
            .unwrap(),
        )
        .unwrap();
    state
        .stage("child", 1, Event::Request(1, Operation::Place))
        .unwrap();
    state
        .stage("child", 2, Event::Accepted(1, "42".into()))
        .unwrap();
    let original = key.commit(0, &state).await.unwrap();
    let venue = Standin::default();
    venue.with(|s| {
        s.positions.insert(SUB.into(),vec![("BTC".into(),"1".into())]);
        s.fills.insert(SUB.into(),vec![serde_json::json!({"coin":"BTC","side":"B","sz":"1","px":"40000","oid":42,"tid":80,"cloid":client,"time":now_ms()})]);
    });
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until_async("verified startup fill", || async {
        key.read::<()>()
            .await
            .unwrap()
            .is_some_and(|(rev, s)| rev > original && s.positions.get("BTC") == Some(&1.into()))
    })
    .await;
    let verified = key.read::<()>().await.unwrap().unwrap().0;
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    venue.with(|s| {
        s.positions
            .insert(SUB.into(), vec![("BTC".into(), "2".into())]);
    });
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until("recovery block", || {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .is_some_and(|r| r["accounts"]["acct_s1"]["recovery_blocked"] == true)
    })
    .await;
    publish(&markets, &place(2), "startup-drift").await;
    until_async("reconciliation refusal", || async {
        newest(&broker, "s1", "refusals")
            .await
            .is_some_and(|r| r["reason"] == "account checkpoint requires reconciliation")
    })
    .await;
    assert_eq!(placed(&venue), 0);
    assert_eq!(key.read::<()>().await.unwrap().unwrap().0, verified);
    venue.rest(SUB, place(3).command.cloid());
    let mut cancel = place(4);
    cancel.command = Command::CancelStrategy;
    publish(&markets, &cancel, "startup-cancel").await;
    until("cancel on blocked account", || {
        venue.open_on(SUB).is_empty()
    })
    .await;
    let _ = stop.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn enrolled_account_keeps_live_fills_and_yields_to_a_new_revision() {
    use galata_exec::checkpoint::Checkpoint;
    use galata_exec_core::recovery::Snapshot;
    use galata_wire::execution::State;
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let m = place(1);
    let client = m.command.cloid().unwrap().to_owned();
    let key = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    let initial = key
        .commit(0, &Snapshot::new(m.venue, m.alias, ()))
        .await
        .unwrap();
    let venue = Standin::default();
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until_async("ownership verified", || async {
        key.read::<()>().await.unwrap().unwrap().0 > initial
    })
    .await;
    publish(&markets, &place(1), "continuous-first").await;
    until_async("mapped placement", || async {
        key.read::<()>()
            .await
            .unwrap()
            .unwrap()
            .1
            .child(&client)
            .is_some_and(|c| c.report().value.state == State::Open)
    })
    .await;
    let oid = venue.open_on(SUB)[0].oid.to_string();
    for _ in 0..2 {
        ledger(&broker, fill_event(&oid, "81", "bid", "0.0004")).await;
    }
    let mut cancelled = order_event(&oid, &client);
    if let galata_wire::Event::OrderUpdate(ref mut o) = cancelled {
        o.status = Some("canceled".into());
    }
    ledger(&broker, cancelled).await;
    until_async("confirmed cancellation", || async {
        key.read::<()>()
            .await
            .unwrap()
            .unwrap()
            .1
            .child(&client)
            .unwrap()
            .report()
            .value
            .state
            == State::Cancelled
    })
    .await;
    let (rev, state) = key.read::<()>().await.unwrap().unwrap();
    assert_eq!(state.positions["BTC"], galata_wire::Num::new(4, 4));
    let newer = key.commit(rev, &state).await.unwrap();
    publish(&markets, &place(2), "continuous-stale").await;
    until_async("stale writer refused", || async {
        newest(&broker, "s1", "refusals")
            .await
            .is_some_and(|r| r["reason"] == "account checkpoint reservation failed")
    })
    .await;
    assert_eq!(key.read::<()>().await.unwrap().unwrap().0, newer);
    assert_eq!(placed(&venue), 1);
    let mut cancel = place(3);
    cancel.command = Command::CancelStrategy;
    publish(&markets, &cancel, "continuous-cancel").await;
    until("cancel after ownership loss", || {
        venue.open_on(SUB).is_empty()
    })
    .await;
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    // Overlapping history after restart must not count the trade twice.
    venue.with(|s| {
        s.positions
            .insert(SUB.into(), vec![("BTC".into(), "0.0004".into())]);
        s.fills.insert(
            SUB.into(),
            vec![
                serde_json::json!({"coin":"BTC","side":"B","sz":"0.0004","px":"41000",
            "oid":oid.parse::<u64>().unwrap(),"tid":81,"cloid":client,"time":now_ms()}),
            ],
        );
    });
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until_async("new owner replays the same fill", || async {
        let (revision, restored) = key.read::<()>().await.unwrap().unwrap();
        revision > newer
            && restored.positions["BTC"] == galata_wire::Num::new(4, 4)
            && restored.child(&client).unwrap().report().value.state == State::Cancelled
    })
    .await;
    assert_eq!(placed(&venue), 1);
    // A conflicting replay must latch the block before a later command.
    ledger(&broker, fill_event(&oid, "81", "ask", "0.0004")).await;
    until("conflicting fill blocks the account", || {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .is_some_and(|r| r["accounts"]["acct_s1"]["recovery_blocked"] == true)
    })
    .await;
    let (_, restored) = key.read::<()>().await.unwrap().unwrap();
    assert_eq!(restored.positions["BTC"], galata_wire::Num::new(4, 4));
    publish(&markets, &place(5), "continuous-conflict").await;
    until_async("conflicting execution refused", || async {
        newest(&broker, "s1", "refusals")
            .await
            .is_some_and(|r| r["reason"] == "account checkpoint requires reconciliation")
    })
    .await;
    assert_eq!(placed(&venue), 1);
    let _ = stop.send(());
}

/// An enrolled account takes plain strategy placements only: a trigger, a
/// TWAP and an amend are refused before anything is reserved or signed.
#[tokio::test(flavor = "multi_thread")]
async fn an_enrolled_account_refuses_triggers_twaps_and_amends() {
    use galata_exec::checkpoint::Checkpoint;
    use galata_exec_core::recovery::Snapshot;
    use galata_wire::exec::{PlaceTwap, Trigger, TriggerKind};
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let base = place(1);
    let key = Checkpoint::new(&kv, base.venue.clone(), base.alias.clone());
    let initial = key
        .commit(
            0,
            &Snapshot::new(base.venue.clone(), base.alias.clone(), ()),
        )
        .await
        .unwrap();
    let venue = Standin::default();
    let status = tempfile::tempdir().unwrap();
    let stop = start_through(&broker, &venue, venue.clone(), status.path(), true).await;
    until_async("ownership verified", || async {
        key.read::<()>().await.unwrap().unwrap().0 > initial
    })
    .await;

    let mut trigger = place(2);
    if let Command::Place(p) = &mut trigger.command {
        p.reduce_only = true;
        p.trigger = Some(Trigger {
            kind: TriggerKind::StopLoss,
            price: rust_decimal::Decimal::from_str("40000").unwrap(),
        });
    }
    let mut twap = place(3);
    twap.command = Command::PlaceTwap(PlaceTwap {
        cloid: AlgoId {
            number: 7,
            run: 1,
            seq: 3,
        }
        .to_cloid(),
        ticker: Ticker::new("BTC").unwrap(),
        dex: None,
        side: Side::Bid,
        size: rust_decimal::Decimal::from_str("0.001").unwrap(),
        minutes: 30,
        mid: rust_decimal::Decimal::from_str("41000").unwrap(),
        venue_reduce_only: false,
    });
    let mut amend = place(4);
    amend.command = Command::Amend {
        cloid: AlgoId {
            number: 7,
            run: 1,
            seq: 1,
        }
        .to_cloid(),
        ticker: Ticker::new("BTC").unwrap(),
        dex: None,
        side: Side::Bid,
        price: rust_decimal::Decimal::from_str("41001").unwrap(),
        size: rust_decimal::Decimal::from_str("0.001").unwrap(),
        venue_reduce_only: false,
        trigger: None,
    };
    for (n, mut m) in [(2, trigger), (3, twap), (4, amend)] {
        m.schema = m.command.schema();
        let id = format!("enrolled-unsupported-{n}");
        publish(&markets, &m, &id).await;
        let cloid = m.command.cloid().unwrap().to_owned();
        until_async("unsupported refused", || async {
            newest(&broker, "s1", "refusals").await.is_some_and(|r| {
                r["cloid"] == cloid && r["reason"] == "unsupported for a checkpointed account"
            })
        })
        .await;
    }
    assert_eq!(placed(&venue), 0);
    let _ = stop.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn derive_renewal_keeps_predecessors_and_stops_on_a_stale_revision() {
    derive_journal(DeriveCase::Renew).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn derive_reports_uncertain_placement_without_signing_again() {
    derive_journal(DeriveCase::Uncertain).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn derive_withdrawal_survives_a_timeout_without_renewing_the_order() {
    derive_journal(DeriveCase::Withdraw).await;
}

enum DeriveCase {
    Renew,
    Uncertain,
    Withdraw,
}

async fn derive_journal(case: DeriveCase) {
    use galata_exec::checkpoint::withdrawals::Withdrawals;
    let uncertain = matches!(case, DeriveCase::Uncertain);
    let withdraw = matches!(case, DeriveCase::Withdraw);
    use galata_exec::{
        checkpoint::Checkpoint,
        derive::{KeyGate, KeyStanding, Subaccounts, check_universes},
        derive_exec::DeriveExec,
        derive_mmp::{MmpGate, check_mmp},
        derive_order::Signer as DeriveSigner,
        derive_serve::{self, DeriveServing},
        derive_sign::{Chain, OrderKey},
        derive_standin::DeriveStandin,
    };
    use galata_exec_core::recovery::{Fact, Observation, Snapshot};
    use serde_json::json;
    use std::sync::Arc;
    const SUB_ID: u64 = 125903;
    const ALIAS: &str = "purse_s4";
    const DX: &str = "derive-xyz";
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let bus = async_nats::jetstream::new(markets);
    bus.get_key_value(streams::ALGOS_BUCKET)
        .await
        .unwrap()
        .put(
            "a1",
            serde_json::to_vec(&json!({
                "strategy":"s1","venue":DX,"alias":ALIAS,"number":7,"enabled":true,
                "limits":{"order_usd":"1000000","instrument_usd":"1000000","gross_usd":"1000000"}
            }))
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    let executor = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(executor.clone())
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let mut m = place(1);
    m.venue = Venue::new(DX).unwrap();
    m.alias = Account::new(ALIAS).unwrap();
    let Command::Place(p) = &mut m.command else {
        unreachable!()
    };
    p.ticker = Ticker::new("ETH-PERP").unwrap();
    p.size = galata_wire::Num::new(1, 1);
    p.price = 2000.into();
    let label = p.cloid.clone();
    let checkpoint = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    let initial = checkpoint
        .commit(
            0,
            &Snapshot::new(
                m.venue.clone(),
                m.alias.clone(),
                withdraw.then(Withdrawals::default),
            ),
        )
        .await
        .unwrap();
    let v = DeriveStandin::default();
    let now = now_ms();
    v.with(|s| {
        s.now_s = now / 1000;
        s.universes.insert(SUB_ID, 1);
        s.instruments.insert("ETH-PERP".into(), 1);
        s.set_mmp(SUB_ID, "ETH", false);
        s.tickers.insert(
            "ETH-PERP".into(),
            json!({"t":now,"I":"3000","M":"3000","option_pricing":null}),
        );
    });
    let subs = Subaccounts([(ALIAS.to_owned(), SUB_ID)].into());
    let universes = check_universes(&v, &subs, &[(ALIAS.to_owned(), "PRIME".to_owned())].into())
        .await
        .unwrap();
    let traded = [(ALIAS.to_owned(), ["ETH".to_owned()].into())].into();
    let mmp = Arc::new(MmpGate::passed(
        check_mmp(&v, &subs, &traded).await.unwrap(),
    ));
    let key = Arc::new(KeyGate::passed(KeyStanding {
        expiry_ms: Some(now + 90 * 86_400_000),
        days_left: Some(90),
        warn: false,
    }));
    let signer = DeriveSigner::new(
        OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap(),
        Chain::Mainnet,
        [0x22; 20],
    );
    // Short synthetic lifetime to exercise the real timer and pacer.
    let exec = DeriveExec::new(
        v.clone(),
        signer,
        subs,
        universes,
        key.clone(),
        mmp.clone(),
        6,
    );
    let status = tempfile::tempdir().unwrap();
    let serving = DeriveServing {
        status: status.path().to_owned(),
        books_from_ms: None,
        adopt_after_ms: 0,
        journal_placements: true,
        key_check: Duration::from_secs(60),
        warn_days: 14,
        key,
        mmp,
        matching_share: 1.0,
        exec_share: 0.5,
        max_wait_secs: 5,
    };
    let (stop, done) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(derive_serve::serve(exec, executor, serving, async {
        let _ = done.await;
    }));
    until_async("Derive checkpoint ownership", || async {
        checkpoint
            .read::<Option<Withdrawals>>()
            .await
            .unwrap()
            .unwrap()
            .0
            > initial
    })
    .await;
    m.received_micros = (now_ms() * 1000) as i64;
    if uncertain {
        let entry = json!({"protocol":"1","body":{"command":m,"state":"unknown"}});
        kv.create(
            format!("v1.{DX}.{ALIAS}.{label}"),
            serde_json::to_vec(&entry).unwrap().into(),
        )
        .await
        .unwrap();
    }
    bus.publish(
        exec_orders_subject(DX, ALIAS),
        serde_json::to_vec(&m).unwrap().into(),
    )
    .await
    .unwrap()
    .await
    .unwrap();
    if withdraw {
        let read = || async {
            checkpoint
                .read::<Option<Withdrawals>>()
                .await
                .unwrap()
                .unwrap()
                .1
        };
        until_async("mapped Derive placement", || async {
            read().await.client_for_order("order-1") == Some(label.as_str())
        })
        .await;
        v.with(|s| s.unanswered = true);
        m.command = Command::Cancel {
            cloid: label.clone(),
            ticker: Ticker::new("ETH-PERP").unwrap(),
            dex: None,
        };
        bus.publish(
            exec_orders_subject(DX, ALIAS),
            serde_json::to_vec(&m).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
        until_async("reserved Derive cancellation", || async {
            read().await.managed.unwrap().attempts(&label) == Some(1)
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(v.with(|s| s.open_with(&label).len()), 1);
        v.with(|s| s.unanswered = false);
        until("Derive timer retried through pacer", || {
            v.with(|s| s.open_with(&label).is_empty())
        })
        .await;
        assert_eq!(read().await.managed.unwrap().attempts(&label), Some(2));
        assert!(!v.with(|s| s.asked.contains(&"private/replace")));
        assert!(v.with(|s| s.asked.contains(&"private/cancel")));
        stop.send(()).unwrap();
        task.await.unwrap().unwrap();
        return;
    }
    if uncertain {
        let algos = as_identity(
            &broker,
            galata_broker::GALATA_ALGOS,
            galata_broker::GALATA_ALGOS_INBOX,
        )
        .await;
        let stream = async_nats::jetstream::new(algos)
            .get_stream(streams::STRATEGY_WINDOW_STREAM)
            .await
            .unwrap();
        let subject = streams::strategy_subject(DX, ALIAS, "s1", "order_updates");
        until_async("unknown strategy placement", || async {
            stream
                .get_last_raw_message_by_subject(&subject)
                .await
                .is_ok()
        })
        .await;
        let raw = stream
            .get_last_raw_message_by_subject(&subject)
            .await
            .unwrap();
        let u: galata_wire::exec::window::OrderUpdate =
            serde_json::from_slice(&raw.payload).unwrap();
        assert_eq!(u.cloid, label);
        assert_eq!(u.status, "unknown");
        assert_eq!(v.with(|s| s.signed()), 0);
        let _ = stop.send(());
        task.await.unwrap().unwrap();
        return;
    }
    until_async("durable renewal", || async {
        checkpoint
            .read::<()>()
            .await
            .unwrap()
            .unwrap()
            .1
            .client_for_order("order-2")
            == Some(label.as_str())
    })
    .await;
    let (rev, state) = checkpoint.read::<()>().await.unwrap().unwrap();
    assert_eq!(state.client_for_order("order-1"), Some(label.as_str()));
    let fact = |order: &str, fact| Observation {
        venue: m.venue.clone(),
        alias: m.alias.clone(),
        ticker: Ticker::new("ETH-PERP").unwrap(),
        client: label.clone(),
        order: order.into(),
        at: now as i64,
        fact,
    };
    let cancelled = state
        .clone()
        .observe([fact("order-1", Fact::Cancelled)])
        .unwrap();
    assert_eq!(
        cancelled.child(&label).unwrap().report().value.state,
        galata_wire::execution::State::Open
    );
    let trade = |order: &str| {
        fact(
            order,
            Fact::Trade("same".into(), Side::Bid, galata_wire::Num::new(1, 2)),
        )
    };
    let mut filled = cancelled
        .observe([trade("order-2"), trade("order-2")])
        .unwrap();
    assert!(filled.begin_renewal(&label, "order-2", 0).is_err());
    let raced = filled
        .observe([trade("order-1"), trade("order-1")])
        .unwrap();
    assert!(raced.renewal_race());
    assert_eq!(raced.positions["ETH-PERP"], galata_wire::Num::new(2, 2));
    let newer = checkpoint.commit(rev, &state).await.unwrap();
    until("stale renewal blocked", || {
        std::fs::read(status.path().join("exec-derive-xyz.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .is_some_and(|r| r["accounts"][ALIAS]["recovery_blocked"] == true)
    })
    .await;
    assert_eq!(checkpoint.read::<()>().await.unwrap().unwrap().0, newer);
    assert_eq!(v.with(|s| s.signed()), 2);
    let _ = stop.send(());
    task.await.unwrap().unwrap();

    // A crash after reserving a replacement leaves an outstanding operation.
    let mut pending = state;
    pending
        .begin_renewal(&label, "order-2", now as i64)
        .unwrap();
    let staged = checkpoint.commit(newer, &pending).await.unwrap();
    let restarted = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    let mut inventory = galata_exec_core::recovery::Inventory {
        venue: m.venue.clone(),
        alias: m.alias.clone(),
        positions: Default::default(),
        open: [(label.clone(), "order-2".to_owned())].into(),
        managed: (),
    };
    assert!(restarted.handover(staged, &inventory).await.is_err());
    let (revision, mut recovered) = restarted.read::<()>().await.unwrap().unwrap();
    assert_eq!(revision, staged);
    assert!(
        recovered
            .confirm_renewal(&label, "order-2", "order-1", now as i64)
            .is_err()
    );
    recovered
        .confirm_renewal(&label, "order-2", "order-3", now as i64)
        .unwrap();
    inventory.open = [(label.clone(), "order-3".to_owned())].into();
    let (confirmed, restored) = restarted
        .recover(
            (revision, recovered),
            &inventory,
            [
                fact("order-1", Fact::Cancelled),
                fact("order-2", Fact::Cancelled),
            ],
        )
        .await
        .unwrap();
    for id in ["order-1", "order-2", "order-3"] {
        assert_eq!(restored.client_for_order(id), Some(label.as_str()));
    }
    assert!(restarted.handover(confirmed, &inventory).await.is_ok());
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_recovery_reports_restore_scoped_controllers_and_count_each_fill_once() {
    use galata_exec::checkpoint::{
        Checkpoint,
        roster::{Declaration, Declarations},
    };
    use galata_exec_core::{
        Child, Event, Operation,
        orders::Instrument,
        recovery::{
            Inventory, Snapshot,
            controllers::{Controller, Controllers, Kind},
        },
        slot::Slot,
        target::Target,
        tracked::Tracked,
    };
    use galata_wire::{
        Envelope, Num,
        execution::{Mode, Owner, Permission, Scoped, State},
    };
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let registry = async_nats::jetstream::new(
        as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await,
    )
    .get_key_value(streams::ALGOS_BUCKET)
    .await
    .unwrap();
    let js = async_nats::jetstream::new(exec);
    let kv = js.get_key_value(streams::PLACEMENTS_BUCKET).await.unwrap();
    let m = place(1);
    let key = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    let instrument = Instrument::new("hyperliquid", "BTC");
    let mut account = Snapshot::new(m.venue.clone(), m.alias.clone(), Controllers::default());
    let mut declarations = Declarations::new();
    let owner = Owner::Strategy("s1".into());
    let other = Owner::Strategy("s2".into());
    fn scoped<T>(m: &Message, id: &str, owner: &Owner, value: T) -> Scoped<T> {
        Scoped {
            venue: m.venue.clone(),
            alias: m.alias.clone(),
            ticker: Ticker::new("BTC").unwrap(),
            intent_id: format!("intent-{id}"),
            logical_id: id.into(),
            owner: owner.clone(),
            permission: Permission::AllowManaged,
            value,
        }
    }
    let a = AlgoId {
        number: 7,
        run: 1,
        seq: 1,
    }
    .to_cloid();
    let b = AlgoId {
        number: 8,
        run: 1,
        seq: 1,
    }
    .to_cloid();
    let mut slot = Slot::new(instrument.clone(), Side::Bid, Default::default());
    for (id, client, oid, who) in [
        ("quote", a.as_str(), "41", &owner),
        ("single", b.as_str(), "42", &other),
    ] {
        let order: galata_wire::Order = serde_json::from_value(serde_json::json!({
            "market":"BTC","side":"bid","order_id":oid,"client_id":client,"order_type":"Limit",
            "limit_price":"41000","size":"1","remaining":"1","status":"open"
        }))
        .unwrap();
        let (kind, controller) = if id == "quote" {
            assert!(slot.adopt(&order, 1));
            (Kind::Slot(Side::Bid), Controller::Slot(slot.clone()))
        } else {
            (
                Kind::Tracked,
                Controller::Tracked(Tracked::adopt(&order, instrument.clone(), 1).unwrap()),
            )
        };
        let child = Child::new(
            scoped(&m, id, who, Num::ONE),
            id.into(),
            client.into(),
            Mode::Managed,
        )
        .unwrap();
        account.reserve_directed(child, Side::Bid).unwrap();
        account
            .stage(id, 1, Event::Request(1, Operation::Place))
            .unwrap();
        account
            .stage(id, 2, Event::Accepted(1, oid.into()))
            .unwrap();
        account
            .managed
            .entries
            .insert(id.into(), scoped(&m, id, who, controller));
        let mut msg = place(1);
        let number = AlgoId::decode(client).unwrap().number;
        if number == 8 {
            msg.algo = "a2".into();
            msg.strategy = "s2".into();
        }
        let Command::Place(p) = &mut msg.command else {
            unreachable!()
        };
        p.cloid = client.into();
        p.size = Num::ONE;
        registry
            .put(
                &msg.algo,
                serde_json::to_vec(&serde_json::json!({
                    "venue":msg.venue,"alias":msg.alias,"strategy":msg.strategy,"number":number
                }))
                .unwrap()
                .into(),
            )
            .await
            .unwrap();
        let journal = serde_json::json!({"protocol":"1","body":{"command":msg,"state":"sent","mappings":[[oid,client]]}});
        kv.put(
            format!("v1.hyperliquid.acct_s1.{client}"),
            serde_json::to_vec(&journal).unwrap().into(),
        )
        .await
        .unwrap();
        declarations.insert(
            id.into(),
            scoped(
                &m,
                id,
                who,
                Declaration {
                    algo: msg.algo,
                    kind,
                    children: [(client.into(), id.into())].into(),
                },
            ),
        );
    }
    let mut target = Target::new(instrument, Default::default());
    target.set(Some(2.into()));
    account.managed.entries.insert(
        "goal".into(),
        scoped(&m, "goal", &owner, Controller::Target(target.clone())),
    );
    declarations.insert(
        "goal".into(),
        scoped(
            &m,
            "goal",
            &owner,
            Declaration {
                algo: "a1".into(),
                kind: Kind::Target,
                children: BTreeMap::new(),
            },
        ),
    );
    let index = key.declare(0, &declarations).await.unwrap();
    assert!(key.declare(0, &declarations).await.is_err());
    assert!(key.collect_roster(&js, index + 1).await.is_err());
    let roster = key.collect_roster(&js, index).await.unwrap();
    let placement = format!("v1.hyperliquid.acct_s1.{a}");
    let original = kv.get(&placement).await.unwrap().unwrap();
    let mut bad: serde_json::Value = serde_json::from_slice(&original).unwrap();
    bad["body"]["state"] = "unknown".into();
    kv.put(&placement, serde_json::to_vec(&bad).unwrap().into())
        .await
        .unwrap();
    assert!(key.collect_roster(&js, index).await.is_err());
    kv.put(&placement, original).await.unwrap();
    let rev = key.commit(0, &account).await.unwrap();
    let mut inventory = Inventory {
        venue: m.venue.clone(),
        alias: m.alias.clone(),
        managed: roster,
        open: [
            (a.as_str().into(), "41".into()),
            (b.as_str().into(), "42".into()),
        ]
        .into(),
        positions: [("BTC".into(), Num::new(4, 1))].into(),
    };
    let frame =
        |event| Envelope::for_account(m.venue.clone(), m.alias.clone(), Some(1000), 1000, event);
    let fill = || frame(fill_event("41", "t1", "bid", "0.4"));
    let venue = Inventory {
        venue: m.venue.clone(),
        alias: m.alias.clone(),
        positions: inventory.positions.clone(),
        open: inventory.open.clone(),
        managed: (),
    };
    assert!(
        key.recover_registered(&js, rev, index + 1, &venue, &[])
            .await
            .is_err()
    );
    let (rev, _) = key
        .recover_registered(&js, rev, index, &venue, &[fill(), fill()])
        .await
        .unwrap();
    // The first owner publishes successfully, then unreadable data blocks
    // the second publication after the checkpoint has already committed.
    let second_key = streams::recovery_report_key("hyperliquid", "acct_s1", 8);
    let backup = kv.get(&second_key).await.unwrap().unwrap();
    kv.put(&second_key, "invalid".into()).await.unwrap();
    let failure = key
        .recover_registered(&js, rev, index, &venue, &[fill(), fill()])
        .await
        .unwrap_err();
    assert!(failure.contains("report publication failed"), "{failure}");
    let (next, partial) = key.read::<Controllers>().await.unwrap().unwrap();
    assert!(next > rev);
    let report_key = streams::recovery_report_key("hyperliquid", "acct_s1", 7);
    let raw = kv.get(&report_key).await.unwrap().unwrap();
    let galata_wire::execution::Envelope::V1(recovered): galata_wire::execution::Envelope<
        galata_wire::execution::RecoveredControllers,
    > = serde_json::from_slice(&raw).unwrap();
    assert_eq!(recovered.revision, next);
    assert!(recovered.matches_assignment("hyperliquid", "acct_s1", "s1", 7));
    let first_write = kv.entry(&report_key).await.unwrap().unwrap().revision;
    // Simulate repair to a readable older owner report.
    let galata_wire::execution::Envelope::V1(mut sibling): galata_wire::execution::Envelope<
        galata_wire::execution::RecoveredControllers,
    > = serde_json::from_slice(&backup).unwrap();
    assert_eq!(sibling.revision, rev);
    assert_eq!(sibling.controllers, partial.controller_reports(&other));
    let encode = |r| serde_json::to_vec(&galata_wire::execution::Envelope::V1(r)).unwrap();
    let old = kv.put(&second_key, backup).await.unwrap();
    let retry = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    assert!(
        retry
            .republish_registered(&js, rev, index, &venue)
            .await
            .is_err()
    );
    assert!(
        retry
            .republish_registered(&js, next, index + 1, &venue)
            .await
            .is_err()
    );
    let mut drift = Inventory {
        venue: venue.venue.clone(),
        alias: venue.alias.clone(),
        positions: venue.positions.clone(),
        open: venue.open.clone(),
        managed: (),
    };
    drift.open.clear();
    assert!(
        retry
            .republish_registered(&js, next, index, &drift)
            .await
            .is_err()
    );
    assert_eq!(kv.entry(&second_key).await.unwrap().unwrap().revision, old);
    retry
        .republish_registered(&js, next, index, &venue)
        .await
        .unwrap();
    sibling.revision = next;
    let repaired = kv.entry(&second_key).await.unwrap().unwrap();
    assert_eq!(repaired.value.as_ref(), encode(sibling.clone()).as_slice());
    retry
        .republish_registered(&js, next, index, &venue)
        .await
        .unwrap();
    assert_eq!(
        kv.entry(&second_key).await.unwrap().unwrap().revision,
        repaired.revision
    );
    assert_eq!(
        kv.entry(&report_key).await.unwrap().unwrap().revision,
        first_write
    );
    sibling.controllers.clear();
    let conflict = kv.put(&second_key, encode(sibling).into()).await.unwrap();
    assert!(
        retry
            .republish_registered(&js, next, index, &venue)
            .await
            .is_err()
    );
    assert_eq!(
        kv.entry(&second_key).await.unwrap().unwrap().revision,
        conflict
    );
    assert_eq!(retry.read::<Controllers>().await.unwrap().unwrap().0, next);
    let reports = partial.controller_reports(&owner);
    assert_eq!(reports, recovered.controllers);
    assert_eq!(reports.len(), 2);
    assert!(reports["goal"].is_empty());
    assert_eq!(reports["quote"][0].value.state, State::Partial);
    assert_eq!(reports["quote"][0].value.filled, Num::new(4, 1));
    assert!(!reports.contains_key("single"));
    assert_eq!(partial.controller_reports(&other).len(), 1);
    assert!(key.restore_controllers(rev, &inventory, &[]).await.is_err());
    inventory.managed.get_mut("quote").unwrap().owner = other;
    assert!(
        key.restore_controllers(next, &inventory, &[])
            .await
            .is_err()
    );
    inventory.managed.get_mut("quote").unwrap().owner = owner.clone();
    let foreign = Envelope::for_account(
        m.venue.clone(),
        Account::new("other").unwrap(),
        Some(1000),
        1000,
        fill().event,
    );
    assert!(
        key.restore_controllers(next, &inventory, &[foreign])
            .await
            .is_err()
    );
    let quote = inventory.managed.get_mut("quote").unwrap();
    quote.value.children.get_mut(a.as_str()).unwrap().price = Some(Num::ONE);
    assert!(
        key.restore_controllers(next, &inventory, &[])
            .await
            .is_err()
    );
    inventory
        .managed
        .get_mut("quote")
        .unwrap()
        .value
        .children
        .get_mut(a.as_str())
        .unwrap()
        .price = Some(41000.into());
    let mut conflict = fill();
    if let galata_wire::Event::Fill(f) = &mut conflict.event {
        f.price = Num::ONE;
    }
    assert!(
        key.restore_controllers(next, &inventory, &[conflict])
            .await
            .is_err()
    );
    let mut cancel = order_event("41", a.as_str());
    if let galata_wire::Event::OrderUpdate(ref mut o) = cancel {
        o.status = Some("cancelled".into());
    }
    assert!(
        key.restore_controllers(next, &inventory, &[frame(cancel.clone())])
            .await
            .is_err()
    );
    assert_eq!(key.read::<Controllers>().await.unwrap().unwrap().0, next);
    inventory.open.remove(&(a.as_str().into(), "41".into()));
    let mut overflow = frame(cancel.clone());
    overflow.at_micros = Some(i64::MAX);
    assert!(
        key.restore_controllers(next, &inventory, &[overflow])
            .await
            .is_err()
    );
    let restarted = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    let (last, restored) = restarted
        .restore_controllers(next, &inventory, &[fill(), frame(cancel.clone())])
        .await
        .unwrap();
    let Controller::Slot(slot) = &restored.managed.entries["quote"].value else {
        panic!()
    };
    assert_eq!(slot.waits_until(), 30_001_000);
    assert_eq!(slot.ended()[0].filled(), Num::new(4, 1));
    assert_eq!(
        restored.managed.entries["goal"].value,
        Controller::Target(target)
    );
    let (revision, again) = restarted
        .restore_controllers(last, &inventory, &[fill(), frame(cancel)])
        .await
        .unwrap();
    assert_eq!(again.managed, restored.managed);
    inventory.positions.insert("BTC".into(), Num::new(5, 1));
    let late = || frame(fill_event("41", "late", "bid", "0.1"));
    // A delayed publisher observes a newer report and must leave it alone.
    let mut later = recovered.clone();
    later.revision = revision + 100;
    let newer = serde_json::to_vec(&galata_wire::execution::Envelope::V1(later)).unwrap();
    kv.put(&report_key, newer.clone().into()).await.unwrap();
    let (_, after) = restarted
        .restore_controllers(revision, &inventory, &[late(), late()])
        .await
        .unwrap();
    assert_eq!(
        kv.get(&report_key).await.unwrap().unwrap().as_ref(),
        newer.as_slice()
    );
    let Controller::Slot(slot) = &after.managed.entries["quote"].value else {
        panic!()
    };
    assert_eq!(slot.waits_until(), 30_001_000);
    assert_eq!(slot.ended()[0].filled(), Num::new(5, 1));
    assert_eq!(
        after.controller_reports(&owner)["quote"][0].value.state,
        State::Cancelled
    );
}

#[tokio::test]
async fn signer_claim_excludes_competitors_and_survives_crash() {
    use galata_exec::checkpoint::SignerClaim;
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let first = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let second = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let venue = "hyperliquid";
    let (a, b) = tokio::join!(
        SignerClaim::acquire(first.clone(), venue),
        SignerClaim::acquire(second.clone(), venue)
    );
    assert_ne!(a.is_ok(), b.is_ok());
    let owner = a.or(b).unwrap();
    SignerClaim::acquire(second.clone(), "derive-xyz")
        .await
        .unwrap()
        .release()
        .await
        .unwrap();
    owner.release().await.unwrap();
    let stale = SignerClaim::acquire(first.clone(), venue).await.unwrap();
    let kv = async_nats::jetstream::new(first)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = "v1.signer.hyperliquid";
    // Simulate an administrative takeover. An old release cannot remove it.
    kv.delete(key).await.unwrap();
    let successor = SignerClaim::acquire(second.clone(), venue).await.unwrap();
    assert!(stale.release().await.is_err());
    drop(successor);
    assert!(SignerClaim::acquire(second, venue).await.is_err());
}

#[tokio::test]
#[ignore = "child process supplied with a disposable broker on stdin"]
async fn signer_crash_child() {
    use galata_exec::checkpoint::SignerClaim;
    let url: String = serde_json::from_reader(std::io::stdin()).unwrap();
    assert!(url.starts_with("nats://127.0.0.1:"));
    let client = galata_exec::bus::connect(&url, &support::password(GALATA_EXEC))
        .await
        .unwrap();
    let _held = SignerClaim::acquire(client, "hyperliquid").await.unwrap();
    // Skip shutdown and all destructors. No key material is involved.
    std::process::exit(73);
}

#[tokio::test]
async fn process_exit_leaves_signer_claim_until_fenced_release() {
    use galata_exec::checkpoint::SignerClaim;
    const VENUE: &str = "hyperliquid";
    const KEY: &str = "v1.signer.hyperliquid";
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let mut child = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--ignored", "--exact", "signer_crash_child"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    serde_json::to_writer(child.stdin.take().unwrap(), &broker.url()).unwrap();
    let child = child.wait_with_output().unwrap();
    assert_eq!(child.status.code(), Some(73), "{child:?}");
    let client = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(client.clone())
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let revision = kv.entry(KEY).await.unwrap().unwrap().revision;
    assert!(SignerClaim::acquire(client.clone(), VENUE).await.is_err());
    // The child has been reaped. Clear only the observed claim in this broker.
    kv.delete_expect_revision(KEY, Some(revision))
        .await
        .unwrap();
    let successor = SignerClaim::acquire(client.clone(), VENUE).await.unwrap();
    assert!(
        kv.delete_expect_revision(KEY, Some(revision))
            .await
            .is_err()
    );
    assert!(SignerClaim::acquire(client.clone(), VENUE).await.is_err());
    successor.release().await.unwrap();
    SignerClaim::acquire(client, VENUE)
        .await
        .unwrap()
        .release()
        .await
        .unwrap();
}

#[tokio::test]
async fn rollback_requires_fresh_evidence_even_when_orders_are_unchanged() {
    use galata_exec::checkpoint::Checkpoint;
    use galata_exec_core::recovery::{Inventory, Snapshot};
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let bucket =
        async_nats::jetstream::new(as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await)
            .get_key_value(streams::PLACEMENTS_BUCKET)
            .await
            .unwrap();
    let m = place(1);
    let reader = || Checkpoint::new(&bucket, m.venue.clone(), m.alias.clone());
    let prior = reader();
    let candidate = reader();
    let snapshot = Snapshot::new(m.venue.clone(), m.alias.clone(), ());
    prior.commit(0, &snapshot).await.unwrap();
    let inventory = || Inventory {
        venue: m.venue.clone(),
        alias: m.alias.clone(),
        positions: Default::default(),
        open: Default::default(),
        managed: (),
    };
    let (before, _) = prior.read::<()>().await.unwrap().unwrap();
    let view = inventory();
    let (left, right) = tokio::join!(
        prior.handover(before, &view),
        candidate.handover(before, &view)
    );
    assert_ne!(left.is_ok(), right.is_ok());
    let (claimed, _) = left.or(right).unwrap();
    // A sequential retry must also fail, even though the broker read now
    // sees the winner's revision and the open set is still empty.
    assert!(prior.handover(before, &view).await.is_err());
    let (fresh, _) = prior.read::<()>().await.unwrap().unwrap();
    assert_eq!(fresh, claimed);
    let (rollback, _) = prior.handover(fresh, &inventory()).await.unwrap();
    assert!(rollback > claimed);
    assert!(candidate.commit(claimed, &snapshot).await.is_err());
    assert_eq!(prior.read::<()>().await.unwrap().unwrap().0, rollback);
}

#[tokio::test(flavor = "multi_thread")]
async fn enrolled_withdrawals_survive_runner_loss_and_fence_stale_retries() {
    use galata_exec::checkpoint::{
        Checkpoint,
        withdrawals::{AccountState, Withdrawals},
    };
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let m = place(1);
    let key = Checkpoint::new(&kv, m.venue.clone(), m.alias.clone());
    use galata_exec_core::recovery::{Fact, Inventory, Observation};
    let inventory = Inventory {
        venue: m.venue.clone(),
        alias: m.alias.clone(),
        positions: Default::default(),
        open: Default::default(),
        managed: (),
    };
    assert!(
        key.transfer_withdrawals(0, true, &inventory, [])
            .await
            .is_err()
    );
    let initial = key
        .commit(0, &AccountState::new(m.venue, m.alias, None))
        .await
        .unwrap();
    let start = key
        .transfer_withdrawals(initial, true, &inventory, [])
        .await
        .unwrap();
    assert!(
        key.transfer_withdrawals(initial, false, &inventory, [])
            .await
            .is_err()
    );
    assert!(
        key.read::<()>().await.is_err(),
        "legacy readers cannot silently take over"
    );
    let venue = Standin::default();
    let status = tempfile::tempdir().unwrap();
    let (stop, worker) = start_joinable(&broker, &venue, venue.clone(), status.path(), true).await;
    let read = || async { key.read::<Option<Withdrawals>>().await.unwrap().unwrap() };
    until_async("verified", || async { read().await.0 > start }).await;
    for seq in 1..=2 {
        let mut m = place(seq);
        let id = m.command.cloid().unwrap().to_owned();
        publish(&markets, &m, &format!("withdraw-place-{seq}")).await;
        until_async("mapped", || async {
            read()
                .await
                .1
                .child(&id)
                .is_some_and(|c| c.report().value.venue_id.is_some())
        })
        .await;
        let oid = venue.open_on(SUB)[0].oid.to_string();
        m.command = Command::Cancel {
            cloid: id.clone(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
        };
        venue.with(|s| s.silent.push("cancelByCloid".into()));
        publish(&markets, &m, &format!("withdraw-{seq}")).await;
        until_async("durable withdrawal", || async {
            read().await.1.managed.unwrap().attempts(&id) == Some(1)
        })
        .await;
        until_async("withdrawal ownership", || async {
            newest(&broker, "s1", "order_updates")
                .await
                .is_some_and(|n| n["status"] == "withdrawal_owned" && n["cloid"] == id)
        })
        .await;
        assert!(newest(&broker, "s2", "order_updates").await.is_none());
        assert_eq!(venue.open_on(SUB).len(), 1);
        let (rev, state) = read().await;
        if seq == 2 {
            let successor = key.commit(rev, &state).await.unwrap();
            venue.with(|s| s.silent.clear());
            until("stale timer blocked", || {
                std::fs::read(status.path().join("exec-hyperliquid.json"))
                    .ok()
                    .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
                    .is_some_and(|r| r["accounts"]["acct_s1"]["recovery_blocked"] == true)
            })
            .await;
            assert_eq!(read().await.0, successor);
            assert_eq!(venue.open_on(SUB).len(), 1);
            until_async("withdrawal returned to its strategy", || async {
                newest(&broker, "s1", "order_updates")
                    .await
                    .is_some_and(|n| n["status"] == "withdrawal_released" && n["cloid"] == id)
            })
            .await;
            assert!(newest(&broker, "s1", "refusals").await.is_none());
            // The strategy's own cancel now reaches the venue.
            publish(&markets, &m, "withdraw-after-release").await;
            until("the released cancel reaches the venue", || {
                venue.open_on(SUB).is_empty()
            })
            .await;
            assert!(
                key.transfer_withdrawals(successor, false, &inventory, [])
                    .await
                    .is_err()
            );
            // Drain through the independent cancellation path and stop the worker.
            m.command = Command::CancelStrategy;
            publish(&markets, &m, "drain-after-fence").await;
            until("strategy drain", || venue.open_on(SUB).is_empty()).await;
            stop.send(()).unwrap();
            worker.await.unwrap();
            assert!(
                key.transfer_withdrawals(successor, false, &inventory, [])
                    .await
                    .is_err()
            );
            let evidence = Observation {
                venue: m.venue,
                alias: m.alias,
                ticker: Ticker::new("BTC").unwrap(),
                client: id.clone(),
                order: oid,
                at: now_ms() as i64,
                fact: Fact::Cancelled,
            };
            let rolled_back = key
                .transfer_withdrawals(successor, false, &inventory, [evidence])
                .await
                .unwrap();
            let (revision, legacy) = key.read::<()>().await.unwrap().unwrap();
            assert_eq!(rolled_back, revision);
            for seq in 1..=2 {
                let order = place(seq);
                assert_eq!(
                    legacy
                        .child(order.command.cloid().unwrap())
                        .unwrap()
                        .report()
                        .value
                        .state,
                    galata_wire::execution::State::Cancelled
                );
            }
            assert!(key.commit(successor, &state).await.is_err());
            break;
        }
        venue.with(|s| s.silent.clear());
        until("executor cancelled without another command", || {
            venue.open_on(SUB).is_empty()
        })
        .await;
        assert_eq!(read().await.1.managed.unwrap().attempts(&id), Some(2));
        let mut end = order_event(&oid, &id);
        if let galata_wire::Event::OrderUpdate(ref mut o) = end {
            o.status = Some("cancelled".into())
        }
        ledger(&broker, end).await;
        until_async("timer cleared on ledger confirmation", || async {
            read().await.1.managed.unwrap().attempts(&id).is_none()
        })
        .await;
    }
    assert_eq!(placed(&venue), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_halt_during_startup_precedes_the_first_order() {
    use galata_exec::venue::VenueError;
    use serde_json::Value;
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };

    #[derive(Clone)]
    struct HaltDuringCleanup(Standin, async_nats::Client, Arc<AtomicBool>);
    impl galata_exec::venue::Venue for HaltDuringCleanup {
        async fn info(&self, body: Value) -> Result<Value, VenueError> {
            if body["type"] == "frontendOpenOrders" && !self.2.swap(true, Ordering::SeqCst) {
                halt(&self.1, true).await;
            }
            self.0.info(body).await
        }
        async fn exchange(&self, body: Value) -> Result<Value, VenueError> {
            self.0.exchange(body).await
        }
    }

    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    record(&markets, "a1", "s1", 7).await;
    let venue = Standin::default();
    let status = tempfile::tempdir().unwrap();
    let through = HaltDuringCleanup(venue.clone(), markets.clone(), Arc::default());
    let (stop, worker) = start_joinable(&broker, &venue, through, status.path(), true).await;
    let reported = |on| {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .is_some_and(|r| r["accounts"]["acct_s1"]["halted"].as_bool() == Some(on))
    };
    until("halt persisted during startup", || reported(true)).await;
    publish(&markets, &place(1), "startup-halt-1").await;
    until_async("refusal while halted", || async {
        newest(&broker, "s1", "refusals")
            .await
            .is_some_and(|r| r["reason"].as_str().unwrap_or_default().contains("halted"))
    })
    .await;
    assert_eq!(placed(&venue), 0);
    halt(&markets, false).await;
    until("resume after startup", || reported(false)).await;
    publish(&markets, &place(2), "startup-halt-2").await;
    until("order after resume", || placed(&venue) == 1).await;
    stop.send(()).unwrap();
    worker.await.unwrap();
}
