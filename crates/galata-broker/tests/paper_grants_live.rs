//! Paper trading's grants, held by a real `nats-server` running the generated
//! table (tests/support) (`add-paper-trading`, design D2 and D10):
//!
//! ```text
//!   markets   publishes paper.orders.>      nobody else does
//!   paper     reads PAPER_ORDERS and MARKETS, publishes accounts.paper.>
//!             and nothing under any other venue's accounts
//!   a ledger  never publishes accounts.paper.>
//! ```

mod support;

use std::time::Duration;

use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::OrderedConfig;
use futures_util::StreamExt;
use galata_broker::streams;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_PAPER,
    GALATA_PAPER_INBOX, ledger_identity, ledger_inbox,
};
use support::{Broker, connect_with};

async fn applied() -> (Broker, async_nats::Client) {
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    (broker, admin)
}

async fn markets(broker: &Broker) -> async_nats::Client {
    connect_with(
        broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await
}

async fn paper(broker: &Broker) -> async_nats::Client {
    connect_with(
        broker,
        GALATA_PAPER,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_PAPER_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await
}

/// Whether a JetStream publish as `client` was acknowledged within 3 s.
async fn acknowledged(client: async_nats::Client, subject: &'static str) -> bool {
    let outcome = tokio::time::timeout(Duration::from_secs(3), async {
        async_nats::jetstream::new(client)
            .publish(subject, "{}".into())
            .await?
            .await
    })
    .await;
    matches!(outcome, Ok(Ok(_)))
}

async fn held(admin: &async_nats::Client, stream: &str) -> u64 {
    async_nats::jetstream::new(admin.clone())
        .get_stream(stream)
        .await
        .unwrap()
        .info()
        .await
        .unwrap()
        .state
        .messages
}

#[tokio::test]
async fn markets_places_a_paper_order_and_the_engine_reads_it() {
    let (broker, _admin) = applied().await;
    let ack = async_nats::jetstream::new(markets(&broker).await)
        .publish("paper.orders.alpha", "{\"place\":1}".into())
        .await
        .expect("published")
        .await
        .expect("acknowledged by the stream");
    assert_eq!(ack.stream, streams::PAPER_ORDER_STREAM);

    let mut replay = async_nats::jetstream::new(paper(&broker).await)
        .get_stream(streams::PAPER_ORDER_STREAM)
        .await
        .expect("galata-paper may read the paper order stream")
        .create_consumer(OrderedConfig {
            filter_subject: "paper.orders.>".into(),
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .expect("and run a consumer of its own on it")
        .messages()
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(5), replay.next())
        .await
        .expect("a message")
        .unwrap()
        .unwrap();
    assert_eq!(first.subject.as_str(), "paper.orders.alpha");
}

#[tokio::test]
async fn the_engine_reads_the_market_window() {
    let (broker, _admin) = applied().await;
    async_nats::jetstream::new(paper(&broker).await)
        .get_stream(streams::MARKET_STREAM)
        .await
        .expect("galata-paper may read the market window")
        .create_consumer(OrderedConfig {
            filter_subject: "markets.>".into(),
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .expect("and run a consumer of its own on it");
}

#[tokio::test]
async fn the_engine_publishes_paper_accounts_and_nothing_else() {
    let (broker, admin) = applied().await;
    assert!(acknowledged(paper(&broker).await, "accounts.paper.alpha.fills").await);
    // The paper engine publishes a real venue's subject: refused.
    assert!(!acknowledged(paper(&broker).await, "accounts.hyperliquid.main.fills").await);
    // Nor may it place a paper order: only galata-markets checks them.
    assert!(!acknowledged(paper(&broker).await, "paper.orders.alpha").await);
    assert_eq!(held(&admin, streams::ACCOUNT_STREAM).await, 1);
    assert_eq!(held(&admin, streams::PAPER_ORDER_STREAM).await, 0);
}

#[tokio::test]
async fn a_ledger_never_publishes_as_paper() {
    let (broker, admin) = applied().await;
    let ledger = connect_with(
        &broker,
        &ledger_identity("hyperliquid"),
        async_nats::ConnectOptions::new().custom_inbox_prefix(ledger_inbox("hyperliquid")),
    )
    .await;
    assert!(!acknowledged(ledger, "accounts.paper.alpha.fills").await);
    assert_eq!(held(&admin, streams::ACCOUNT_STREAM).await, 0);
}

#[tokio::test]
async fn a_capture_never_places_a_paper_order() {
    let (broker, admin) = applied().await;
    let capture = connect_with(
        &broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new(),
    )
    .await;
    assert!(!acknowledged(capture, "paper.orders.alpha").await);
    assert_eq!(held(&admin, streams::PAPER_ORDER_STREAM).await, 0);
}

#[tokio::test]
async fn the_same_order_twice_is_stored_once() {
    let (broker, admin) = applied().await;
    let js = async_nats::jetstream::new(markets(&broker).await);
    for _ in 0..2 {
        let headers = {
            let mut h = async_nats::HeaderMap::new();
            h.insert("Nats-Msg-Id", "alpha:client-order-1");
            h
        };
        let ack = js
            .publish_with_headers("paper.orders.alpha", headers, "{}".into())
            .await
            .unwrap()
            .await
            .expect("acknowledged, the second as a duplicate");
        let _ = ack.duplicate;
    }
    assert_eq!(held(&admin, streams::PAPER_ORDER_STREAM).await, 1);
}

#[test]
#[should_panic(expected = "never a ledger's")]
fn a_ledger_named_paper_is_refused_by_the_table() {
    let _ = galata_broker::grants::table(&["hyperliquid"], &["paper"]);
}
