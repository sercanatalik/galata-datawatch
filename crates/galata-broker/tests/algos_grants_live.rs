//! The algo registry and the algos identity on a real `nats-server` running
//! the generated table (tests/support) (`add-algo-runner`, design D2 and D6):
//! galata-markets writes an algo's record and its changes; the one shared
//! algos identity reads the market window through a consumer of its own and
//! watches the records, and may publish nothing — not a paper order, not a
//! record, not a change.

mod support;

use std::time::Duration;

use async_nats::jetstream::consumer::pull::OrderedConfig;
use futures_util::StreamExt;
use galata_broker::streams;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_ALGOS, GALATA_ALGOS_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX,
};
use support::{Broker, connect_with};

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

async fn ready(broker: &Broker) -> async_nats::Client {
    let admin = as_identity(broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    admin
}

/// Whether a publish through JetStream was stored: an ack within the bound.
async fn stored(client: async_nats::Client, subject: &str) -> bool {
    let attempt = tokio::time::timeout(Duration::from_secs(3), async {
        async_nats::jetstream::new(client)
            .publish(subject.to_string(), "{}".into())
            .await?
            .await
    })
    .await;
    matches!(attempt, Ok(Ok(_)))
}

#[tokio::test]
async fn markets_writes_a_record_and_its_change_and_algos_reads_the_record() {
    let broker = Broker::start();
    let admin = ready(&broker).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let js = async_nats::jetstream::new(markets.clone());
    let kv = js.get_key_value(streams::ALGOS_BUCKET).await.unwrap();
    kv.put(
        "a1",
        r#"{"strategy":"s1","alias":"p1","enabled":false}"#.into(),
    )
    .await
    .unwrap();
    js.publish(streams::algo_changes_subject("a1"), "{}".into())
        .await
        .unwrap()
        .await
        .expect("galata-markets appends a change");
    assert_eq!(
        streams::held(&admin, streams::ALGO_CHANGES_STREAM)
            .await
            .map(|(m, _)| m),
        Some(1)
    );

    // The algos identity watches the bucket and reads the record.
    let algos = as_identity(&broker, GALATA_ALGOS, GALATA_ALGOS_INBOX).await;
    let their_kv = async_nats::jetstream::new(algos)
        .get_key_value(streams::ALGOS_BUCKET)
        .await
        .expect("algos may open the bucket");
    let record = their_kv.get("a1").await.unwrap().expect("the record");
    assert!(std::str::from_utf8(&record).unwrap().contains("\"s1\""));
    let mut watch = their_kv
        .watch("a1")
        .await
        .expect("algos may watch a record");
    kv.put(
        "a1",
        r#"{"strategy":"s1","alias":"p1","enabled":true}"#.into(),
    )
    .await
    .unwrap();
    let seen = tokio::time::timeout(Duration::from_secs(3), watch.next())
        .await
        .expect("the change arrives")
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&seen.value).unwrap().contains("true"));
}

#[tokio::test]
async fn algos_consumes_the_market_window_through_one_multi_filter_consumer() {
    let broker = Broker::start();
    ready(&broker).await;
    let capture = as_identity(
        &broker,
        "datawatch-hyperliquid",
        &galata_broker::capture_inbox("hyperliquid"),
    )
    .await;
    let cjs = async_nats::jetstream::new(capture);
    for subject in [
        "markets.hyperliquid.BTC.quotes",
        "markets.hyperliquid.ETH.quotes",
        "markets.hyperliquid.SOL.quotes",
    ] {
        cjs.publish(subject, "x".into())
            .await
            .unwrap()
            .await
            .unwrap();
    }
    let algos = as_identity(&broker, GALATA_ALGOS, GALATA_ALGOS_INBOX).await;
    let stream = async_nats::jetstream::new(algos)
        .get_stream(streams::MARKET_STREAM)
        .await
        .expect("algos may read the market stream's info");
    let mut messages = stream
        .create_consumer(OrderedConfig {
            filter_subjects: vec![
                "markets.hyperliquid.BTC.>".into(),
                "markets.hyperliquid.SOL.>".into(),
            ],
            ..Default::default()
        })
        .await
        .expect("algos may create a consumer of its own")
        .messages()
        .await
        .unwrap();
    let mut subjects = Vec::new();
    for _ in 0..2 {
        let message = tokio::time::timeout(Duration::from_secs(3), messages.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        subjects.push(message.subject.to_string());
    }
    subjects.sort();
    assert_eq!(
        subjects,
        vec![
            "markets.hyperliquid.BTC.quotes",
            "markets.hyperliquid.SOL.quotes"
        ]
    );
    let none = tokio::time::timeout(Duration::from_millis(500), messages.next()).await;
    assert!(none.is_err(), "ETH was not declared and is not delivered");
}

#[tokio::test]
async fn algos_publishes_no_paper_order_no_record_and_no_change() {
    let broker = Broker::start();
    let admin = ready(&broker).await;
    for subject in ["paper.orders.p1", "$KV.ALGOS.a1", "algos.changes.a1"] {
        let algos = as_identity(&broker, GALATA_ALGOS, GALATA_ALGOS_INBOX).await;
        assert!(
            !stored(algos, subject).await,
            "the algos identity's publish to {subject} was stored"
        );
    }
    for stream in [
        streams::PAPER_ORDER_STREAM,
        streams::ALGOS_STREAM,
        streams::ALGO_CHANGES_STREAM,
    ] {
        assert_eq!(
            streams::held(&admin, stream).await.map(|(m, _)| m),
            Some(0),
            "{stream} holds nothing"
        );
    }
}
