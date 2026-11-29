//! The strategy overrides' bucket on a real `nats-server` running the
//! generated table (tests/support) (`add-strategy-attribution`, design D1):
//! galata-markets puts and reads an order's override and its history; nobody
//! else may write one; a restart keeps them.

mod support;

use std::time::Duration;

use futures_util::StreamExt;
use galata_broker::streams;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_PAPER,
    GALATA_PAPER_INBOX,
};
use support::{Broker, connect_with};

async fn admin(broker: &Broker) -> async_nats::Client {
    connect_with(
        broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await
}

async fn markets(broker: &Broker) -> async_nats::jetstream::kv::Store {
    let client = connect_with(
        broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;
    async_nats::jetstream::new(client)
        .get_key_value(streams::STRATEGIES_BUCKET)
        .await
        .expect("galata-markets may open the bucket")
}

#[tokio::test]
async fn markets_writes_an_override_reads_its_history_and_a_restart_keeps_it() {
    let dir = tempfile::tempdir().unwrap();
    let broker = Broker::start_in(dir.path());
    streams::apply(&admin(&broker).await).await;
    let kv = markets(&broker).await;
    let key = "paper.alpha.1764400000000000001";
    kv.put(key, r#"{"strategy":"trend"}"#.into()).await.unwrap();
    kv.put(key, r#"{"strategy":"momentum"}"#.into())
        .await
        .unwrap();
    let latest = kv.get(key).await.unwrap().unwrap();
    assert_eq!(&latest[..], br#"{"strategy":"momentum"}"#);
    let mut history = kv.history(key).await.unwrap();
    let mut seen = 0;
    while let Ok(Some(Ok(_))) = tokio::time::timeout(Duration::from_secs(2), history.next()).await {
        seen += 1;
    }
    assert_eq!(seen, 2, "both moves are kept");

    broker.stop();
    let broker = Broker::start_in(dir.path());
    let kv = markets(&broker).await;
    let kept = kv.get(key).await.unwrap().unwrap();
    assert_eq!(
        &kept[..],
        br#"{"strategy":"momentum"}"#,
        "kept across a restart"
    );
}

#[tokio::test]
async fn nobody_but_markets_writes_an_override() {
    let broker = Broker::start();
    let admin = admin(&broker).await;
    streams::apply(&admin).await;
    let paper = connect_with(
        &broker,
        GALATA_PAPER,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_PAPER_INBOX)
            .request_timeout(Some(Duration::from_secs(1))),
    )
    .await;
    let refused = tokio::time::timeout(Duration::from_secs(3), async {
        async_nats::jetstream::new(paper)
            .publish("$KV.STRATEGIES.paper.alpha.1", "{}".into())
            .await?
            .await
    })
    .await;
    assert!(
        !matches!(refused, Ok(Ok(_))),
        "galata-paper's write was stored: {refused:?}"
    );
    let held = streams::held(&admin, streams::STRATEGIES_STREAM)
        .await
        .map(|(m, _)| m);
    assert_eq!(held, Some(0));
}
