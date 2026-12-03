//! The backup host's identity on a real `nats-server` running the generated
//! table (`add-state-backup`, design D3): the broker's start makes its four
//! durable consumers; it fetches from them and acknowledges, and is refused
//! publishing, writing a key, making a consumer and reading account data.

mod support;

use std::time::Duration;

use futures_util::StreamExt;
use galata_broker::streams::{self, BACKUP_CONSUMER, STRATEGIES_BUCKET, STRATEGIES_STREAM};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_BACKUP, GALATA_BACKUP_INBOX, GALATA_MARKETS,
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

#[tokio::test]
async fn the_backup_host_fetches_its_consumer_and_nothing_else() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    for (stream, made) in streams::apply_consumers(&admin).await {
        assert!(made.is_ok(), "{stream}: {made:?}");
    }
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    async_nats::jetstream::new(markets)
        .get_key_value(STRATEGIES_BUCKET)
        .await
        .unwrap()
        .put("hyperliquid.main.1", r#"{"strategy":"trend"}"#.into())
        .await
        .unwrap();

    // It reads the override through its consumer, and acknowledges it.
    let backup = as_identity(&broker, GALATA_BACKUP, GALATA_BACKUP_INBOX).await;
    let js = async_nats::jetstream::new(backup.clone());
    let consumer: async_nats::jetstream::consumer::PullConsumer = js
        .get_stream(STRATEGIES_STREAM)
        .await
        .expect("backup may read the stream's info")
        .get_consumer(BACKUP_CONSUMER)
        .await
        .expect("backup may read its own consumer");
    let mut batch = consumer.fetch().max_messages(10).messages().await.unwrap();
    let message = tokio::time::timeout(Duration::from_secs(3), batch.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(
        std::str::from_utf8(&message.payload)
            .unwrap()
            .contains("trend")
    );
    message.ack().await.expect("backup may acknowledge");

    // Refused everything else.
    let put = js
        .get_key_value("ALGOS")
        .await
        .map(|kv| async move { kv.put("a1", "{}".into()).await });
    if let Ok(put) = put {
        assert!(
            tokio::time::timeout(Duration::from_secs(3), put)
                .await
                .map_or(true, |r| r.is_err()),
            "backup wrote a key"
        );
    }
    let made = tokio::time::timeout(
        Duration::from_secs(3),
        js.get_stream(STRATEGIES_STREAM)
            .await
            .unwrap()
            .create_consumer(async_nats::jetstream::consumer::pull::Config {
                durable_name: Some("mine".into()),
                ..Default::default()
            }),
    )
    .await;
    assert!(
        made.map_or(true, |r| r.is_err()),
        "backup made a consumer of its own"
    );
    let published = tokio::time::timeout(Duration::from_secs(3), async {
        js.publish("algos.changes.a1", "{}".into()).await?.await
    })
    .await;
    assert!(published.map_or(true, |r| r.is_err()), "backup published");
    let accounts = tokio::time::timeout(
        Duration::from_secs(3),
        js.get_stream(streams::ACCOUNT_STREAM),
    )
    .await;
    assert!(
        accounts.map_or(true, |r| r.is_err()),
        "backup read the account window"
    );
}
