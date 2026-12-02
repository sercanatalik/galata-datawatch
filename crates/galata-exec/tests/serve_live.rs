//! galata-exec served against a real `nats-server` running the generated
//! table, and a stand-in venue (`execution-gateway`, tasks 6.5 to 6.7):
//! galata-markets publishes commands and halts; galata-exec clears what an
//! earlier run left, executes each command once, follows a halt, and keeps
//! it across a restart.
//!
//! ```text
//!   markets --exec.orders.hyperliquid.main_s1--> galata-exec --> stand-in venue
//!   markets --KV_EXEC hyperliquid.main_s1-----^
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
        alias: Account::new("main_s1").unwrap(),
        algo: "a1".into(),
        strategy: "s1".into(),
        received_micros: 1,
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
        }),
    }
}

async fn publish(markets: &async_nats::Client, message: &Message, id: &str) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    async_nats::jetstream::new(markets.clone())
        .publish_with_headers(
            exec_orders_subject("hyperliquid", "main_s1"),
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
            "hyperliquid.main_s1",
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
    let accounts = Resolved(BTreeMap::from([(
        "main_s1".to_string(),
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
    let exec = Exec::new("hyperliquid", venue.clone(), signer, accounts, assets, 0.9);
    let client = as_identity(broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (venue, status) = (venue.clone(), status.to_path_buf());
    tokio::spawn(async move {
        let result = serve(
            exec,
            &venue,
            client,
            Serving {
                venue: "hyperliquid".into(),
                aliases: vec!["main_s1".into()],
                status,
                wallet: WalletCheck {
                    master: Address::parse(MASTER).unwrap(),
                    agent,
                    warn_days: 14,
                },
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
    stop
}

async fn until(what: &str, ok: impl Fn() -> bool) {
    for _ in 0..100 {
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
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    venue.rest(SUB, None); // left by an earlier run

    let stop = start(&broker, &venue, status.path()).await;
    until("the start cancel", || venue.open_on(SUB).is_empty()).await;

    // Once, however often it arrives.
    publish(&markets, &place(1), "main_s1:place:1").await;
    until("the placement", || placed(&venue) == 1).await;
    publish(&markets, &place(1), "main_s1:place:1-retried-later").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(placed(&venue), 1, "a repeat is not sent");

    // A halt cancels everything and holds new orders back.
    halt(&markets, true).await;
    until("the halt's cancel", || venue.open_on(SUB).is_empty()).await;
    publish(&markets, &place(2), "main_s1:place:2").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(placed(&venue), 1, "halted: not sent");

    // Across a restart.
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    let stop = start(&broker, &venue, status.path()).await;
    publish(&markets, &place(3), "main_s1:place:3").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(placed(&venue), 1, "still halted after the restart");

    // Resumed.
    halt(&markets, false).await;
    publish(&markets, &place(4), "main_s1:place:4").await;
    until("the placement after the resume", || placed(&venue) == 2).await;

    // The heartbeat the guard reads.
    let beat = galata_exec::run::heartbeat(status.path(), "hyperliquid").expect("a heartbeat");
    assert!(now_ms() - beat < 10_000);
    let _ = stop.send(());
}
