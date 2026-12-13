//! How far the backup host's live copy is behind, read from a real
//! `nats-server` running the generated table (`add-state-backup`, task 5.1):
//! galata-markets reads the `backup` consumers with its own identity; a
//! change unacknowledged is counted, and an acknowledgement clears it. Where
//! no `backup` consumer exists, or the backup host has never read one, nothing
//! is judged.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::time::Duration;

use futures_util::StreamExt;
use galata_broker::streams::{self, BACKUP_CONSUMER, STRATEGIES_BUCKET, STRATEGIES_STREAM};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_BACKUP, GALATA_BACKUP_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX,
};
use galata_markets::backup::{CopyWatch, read};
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
async fn an_unacknowledged_change_is_counted_and_an_acknowledgement_clears_it() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let js = async_nats::jetstream::new(markets.clone());

    // No backup consumer yet: the backup host is not deployed.
    let watch = CopyWatch::default();
    read(&js, &watch).await;
    assert_eq!(watch.lags(), None);

    for (stream, made) in streams::apply_consumers(&admin).await {
        assert!(made.is_ok(), "{stream}: {made:?}");
    }
    js.get_key_value(STRATEGIES_BUCKET)
        .await
        .unwrap()
        .put("hyperliquid.acct.1", r#"{"strategy":"trend"}"#.into())
        .await
        .unwrap();
    // The consumers exist and a change waits, but no backup host has ever
    // read: it is not deployed, and nothing is judged.
    read(&js, &watch).await;
    assert_eq!(
        watch.lags(),
        None,
        "a backup host not deployed is not behind"
    );

    // The backup host copies it and acknowledges.
    let backup = as_identity(&broker, GALATA_BACKUP, GALATA_BACKUP_INBOX).await;
    let consumer: async_nats::jetstream::consumer::PullConsumer =
        async_nats::jetstream::new(backup)
            .get_stream(STRATEGIES_STREAM)
            .await
            .unwrap()
            .get_consumer(BACKUP_CONSUMER)
            .await
            .unwrap();
    let copy_one = || async {
        let mut batch = consumer.fetch().max_messages(10).messages().await.unwrap();
        let message = tokio::time::timeout(Duration::from_secs(3), batch.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        message.double_ack().await.unwrap();
    };
    copy_one().await;
    read(&js, &watch).await;
    let lags = watch.lags().expect("the backup host has read: judged");
    assert_eq!(lags.len(), streams::BACKED_UP.len(), "{lags:?}");
    let strategies = lags.iter().find(|l| l.stream == STRATEGIES_STREAM).unwrap();
    assert_eq!(strategies.unacknowledged, 0);
    assert_eq!(strategies.behind_since_micros, None);

    // Deployed, a change not yet copied is counted, on every stream.
    let written = galata_markets::now_micros();
    js.get_key_value(STRATEGIES_BUCKET)
        .await
        .unwrap()
        .put("hyperliquid.acct.2", r#"{"strategy":"carry"}"#.into())
        .await
        .unwrap();
    read(&js, &watch).await;
    let lags = watch.lags().unwrap();
    let strategies = lags.iter().find(|l| l.stream == STRATEGIES_STREAM).unwrap();
    assert_eq!(strategies.unacknowledged, 1);
    assert!(strategies.behind_since_micros.is_some());

    // galata-markets restarts with the change still uncopied: a watch that
    // remembers nothing counts from when the change was written, read from
    // the broker, not from the restart (2026-12-03).
    tokio::time::sleep(Duration::from_secs(2)).await;
    let restarted = CopyWatch::default();
    read(&js, &restarted).await;
    let lags = restarted.lags().unwrap();
    let strategies = lags.iter().find(|l| l.stream == STRATEGIES_STREAM).unwrap();
    let since = strategies.behind_since_micros.expect("still behind");
    assert!(
        (written - 1_000_000..written + 1_000_000).contains(&since),
        "behind since {since}, the change written at {written}: counted from the restart"
    );

    // Copied: cleared.
    copy_one().await;
    read(&js, &watch).await;
    let lags = watch.lags().unwrap();
    let strategies = lags.iter().find(|l| l.stream == STRATEGIES_STREAM).unwrap();
    assert_eq!(strategies.unacknowledged, 0);
    assert_eq!(strategies.behind_since_micros, None);
}
