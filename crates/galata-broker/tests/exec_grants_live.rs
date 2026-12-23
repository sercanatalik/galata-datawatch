//! Real algo execution's streams and the exec identity on a real
//! `nats-server` running the generated table (tests/support)
//! (`add-hyperliquid-algo-execution`, `bus-streams` and `algo-deployment`
//! deltas): galata-markets alone publishes real algo orders and writes the
//! halts; galata-exec alone reads the orders and publishes the strategy
//! window; the algos identity reads the window and publishes nothing.

mod support;

use std::time::Duration;

use async_nats::jetstream::consumer::pull::Config as PullConfig;
use futures_util::StreamExt;
use galata_broker::streams;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_ALGOS, GALATA_ALGOS_INBOX, GALATA_EXEC, GALATA_EXEC_GUARD,
    GALATA_EXEC_GUARD_INBOX, GALATA_EXEC_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_PAPER,
    GALATA_PAPER_INBOX,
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

/// Whether a publish through JetStream was stored, with an optional message
/// id: an ack within the bound.
async fn stored(client: async_nats::Client, subject: &str, id: Option<&str>) -> bool {
    let attempt = tokio::time::timeout(Duration::from_secs(3), async {
        let js = async_nats::jetstream::new(client);
        let mut headers = async_nats::HeaderMap::new();
        if let Some(id) = id {
            headers.insert("Nats-Msg-Id", id);
        }
        js.publish_with_headers(subject.to_string(), headers, "{}".into())
            .await?
            .await
    })
    .await;
    matches!(attempt, Ok(Ok(_)))
}

const ORDERS: &str = "exec.orders.hyperliquid.acct_s2";

#[tokio::test]
async fn markets_publishes_a_real_order_once_and_exec_reads_and_acknowledges_it() {
    let broker = Broker::start();
    let admin = ready(&broker).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    assert!(stored(markets.clone(), ORDERS, Some("acct_s2:place:x1")).await);
    assert!(
        stored(markets, ORDERS, Some("acct_s2:place:x1")).await,
        "a repeat is answered"
    );
    assert_eq!(
        streams::held(&admin, streams::EXEC_ORDER_STREAM)
            .await
            .map(|(m, _)| m),
        Some(1),
        "and stored once"
    );

    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let stream = async_nats::jetstream::new(exec)
        .get_stream(streams::EXEC_ORDER_STREAM)
        .await
        .expect("exec may read the order stream's info");
    let consumer = stream
        .create_consumer(PullConfig {
            durable_name: Some("exec-hyperliquid-acct_s2".into()),
            filter_subject: ORDERS.into(),
            ..Default::default()
        })
        .await
        .expect("exec may create a consumer of its own");
    let mut messages = consumer.messages().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), messages.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    message.ack().await.expect("exec may acknowledge");
}

#[tokio::test]
async fn nobody_else_publishes_a_real_order() {
    let broker = Broker::start();
    let admin = ready(&broker).await;
    for (identity, inbox) in [
        (GALATA_PAPER, GALATA_PAPER_INBOX),
        (GALATA_ALGOS, GALATA_ALGOS_INBOX),
        (GALATA_EXEC, GALATA_EXEC_INBOX),
    ] {
        let client = as_identity(&broker, identity, inbox).await;
        assert!(
            !stored(client, ORDERS, None).await,
            "{identity}'s order was stored"
        );
    }
    assert_eq!(
        streams::held(&admin, streams::EXEC_ORDER_STREAM)
            .await
            .map(|(m, _)| m),
        Some(0)
    );
}

#[tokio::test]
async fn exec_alone_publishes_the_strategy_window_and_algos_read_its_newest_set() {
    let broker = Broker::start();
    let admin = ready(&broker).await;
    let subject = streams::strategy_subject("hyperliquid", "acct_s2", "s1", "positions");
    for (identity, inbox) in [
        (GALATA_MARKETS, GALATA_MARKETS_INBOX),
        (GALATA_ALGOS, GALATA_ALGOS_INBOX),
    ] {
        let client = as_identity(&broker, identity, inbox).await;
        assert!(
            !stored(client, &subject, None).await,
            "{identity} published the window"
        );
    }
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    assert!(stored(exec, &subject, None).await, "exec publishes it");
    assert_eq!(
        streams::held(&admin, streams::STRATEGY_WINDOW_STREAM)
            .await
            .map(|(m, _)| m),
        Some(1)
    );

    // A runner joining reads s1's newest set at once.
    let algos = as_identity(&broker, GALATA_ALGOS, GALATA_ALGOS_INBOX).await;
    let newest = async_nats::jetstream::new(algos)
        .get_stream(streams::STRATEGY_WINDOW_STREAM)
        .await
        .expect("algos may read the window's info")
        .get_last_raw_message_by_subject(&subject)
        .await
        .expect("algos may read a strategy's newest set");
    assert_eq!(newest.subject.as_str(), subject);
}

#[tokio::test]
async fn markets_alone_writes_a_halt_and_exec_reads_it() {
    let broker = Broker::start();
    ready(&broker).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let kv = async_nats::jetstream::new(markets)
        .get_key_value(streams::EXEC_BUCKET)
        .await
        .unwrap();
    kv.put("hyperliquid.acct_s2", r#"{"halted":true}"#.into())
        .await
        .expect("markets writes a halt");

    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let theirs = async_nats::jetstream::new(exec.clone())
        .get_key_value(streams::EXEC_BUCKET)
        .await
        .expect("exec may open the halts");
    let halt = theirs
        .get("hyperliquid.acct_s2")
        .await
        .unwrap()
        .expect("the halt");
    assert!(std::str::from_utf8(&halt).unwrap().contains("true"));
    assert!(
        !stored(exec, "$KV.EXEC.hyperliquid.acct_s2", None).await,
        "exec writes no halt"
    );
}

/// **galata-exec alone writes a TWAP record; galata-markets and the guard
/// read it, and the guard nothing else** (`add-exec-twap-orders`, design D2).
#[tokio::test]
async fn exec_alone_writes_a_twap_record_and_the_guard_reads_it_alone() {
    let broker = Broker::start();
    ready(&broker).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::EXEC_TWAPS_BUCKET)
        .await
        .unwrap();
    kv.put("hyperliquid.acct.71", r#"{"twap_id":71}"#.into())
        .await
        .expect("exec writes a TWAP record");

    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let theirs = async_nats::jetstream::new(markets.clone())
        .get_key_value(streams::EXEC_TWAPS_BUCKET)
        .await
        .expect("markets may open the records");
    assert!(theirs.get("hyperliquid.acct.71").await.unwrap().is_some());
    assert!(
        !stored(markets, "$KV.EXEC_TWAPS.hyperliquid.acct.72", None).await,
        "markets writes no TWAP record"
    );

    let guard = as_identity(&broker, GALATA_EXEC_GUARD, GALATA_EXEC_GUARD_INBOX).await;
    let read = async_nats::jetstream::new(guard.clone())
        .get_key_value(streams::EXEC_TWAPS_BUCKET)
        .await
        .expect("the guard may open the records");
    assert!(read.get("hyperliquid.acct.71").await.unwrap().is_some());
    let mut keys = read.keys().await.expect("the guard may list the keys");
    assert_eq!(keys.next().await.unwrap().unwrap(), "hyperliquid.acct.71");
    assert!(
        !stored(guard.clone(), "$KV.EXEC_TWAPS.hyperliquid.acct.72", None).await,
        "the guard writes no record"
    );
    assert!(
        !stored(guard.clone(), ORDERS, None).await,
        "the guard places no order"
    );
    // No other bucket.
    let halts = async_nats::jetstream::new(guard)
        .get_key_value(streams::EXEC_BUCKET)
        .await;
    assert!(halts.is_err(), "the guard opens no other bucket");
}

#[tokio::test]
async fn executor_alone_claims_placements_under_the_versioned_namespace() {
    let broker = Broker::start();
    ready(&broker).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec.clone())
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    for alias in ["alpha", "beta"] {
        let key = format!("v1.hyperliquid.{alias}.same");
        let rev = kv.update(&key, "pending".into(), 0).await.unwrap();
        assert!(kv.update(&key, "again".into(), 0).await.is_err());
        kv.update(&key, "sent".into(), rev).await.unwrap();
        assert_eq!(&kv.get(&key).await.unwrap().unwrap()[..], b"sent");
    }
    assert!(!stored(exec, "$KV.PLACEMENTS.unversioned", None).await);
    for (who, inbox) in [
        (GALATA_MARKETS, GALATA_MARKETS_INBOX),
        (GALATA_EXEC_GUARD, GALATA_EXEC_GUARD_INBOX),
    ] {
        let other = as_identity(&broker, who, inbox).await;
        assert!(
            !stored(
                other.clone(),
                "$KV.PLACEMENTS.v1.hyperliquid.alpha.same",
                None
            )
            .await
        );
        assert!(
            async_nats::jetstream::new(other)
                .get_key_value(streams::PLACEMENTS_BUCKET)
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn recovery_reports_allow_only_markets_to_read_the_projection() {
    let broker = Broker::start();
    ready(&broker).await;
    let exec = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = streams::recovery_report_key("hyperliquid", "acct", 7);
    kv.put(&key, "report".into()).await.unwrap();
    let private = "v1.11.hyperliquid.acct";
    kv.put(private, "private".into()).await.unwrap();
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let algos = as_identity(&broker, GALATA_ALGOS, GALATA_ALGOS_INBOX).await;
    let read = streams::recovery_report_subject(&key);
    let report = markets
        .request(read.clone(), Default::default())
        .await
        .unwrap();
    assert_eq!(&report.payload[..], b"report");
    let subject = format!("$KV.PLACEMENTS.{key}");
    let (raw, direct, write) = tokio::join!(
        markets.request(
            streams::recovery_report_subject(private),
            Default::default()
        ),
        algos.request(read, Default::default()),
        stored(markets.clone(), &subject, None)
    );
    assert!(raw.is_err() && direct.is_err() && !write);
}
