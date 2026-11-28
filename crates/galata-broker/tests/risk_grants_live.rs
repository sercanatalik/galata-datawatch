//! galata-risk's grant, held by a real `nats-server` running the generated
//! table (tests/support): it publishes the book's risk, acknowledged on its
//! own inbox; nobody else may; and galata-markets reads it back from the
//! stream (`add-risk-controls`, design D1 and D5).

mod support;

use std::time::Duration;

use async_nats::jetstream::consumer::DeliverPolicy;
use async_nats::jetstream::consumer::pull::OrderedConfig;
use futures_util::StreamExt;
use galata_broker::streams;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_RISK,
    GALATA_RISK_INBOX,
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

#[tokio::test]
async fn risk_publishes_the_book_and_galata_markets_reads_it_back() {
    let (broker, _admin) = applied().await;
    let risk = connect_with(
        &broker,
        GALATA_RISK,
        async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_RISK_INBOX),
    )
    .await;
    let ack = async_nats::jetstream::new(risk)
        .publish("risk.book.figures", "{\"schema\":1}".into())
        .await
        .expect("published")
        .await
        .expect("acknowledged by the stream");
    assert_eq!(ack.stream, streams::RISK_STREAM);

    let markets = connect_with(
        &broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;
    let mut replay = async_nats::jetstream::new(markets)
        .get_stream(streams::RISK_STREAM)
        .await
        .expect("galata-markets may read the risk stream")
        .create_consumer(OrderedConfig {
            filter_subject: "risk.>".into(),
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
    assert_eq!(first.subject.as_str(), "risk.book.figures");
    assert_eq!(first.payload.as_ref(), b"{\"schema\":1}");
}

#[tokio::test]
async fn nobody_but_risk_publishes_risk() {
    let (broker, admin) = applied().await;
    // Capture's identity, publishing where only galata-risk may: refused, so
    // no acknowledgement arrives and the stream stays empty.
    let capture = connect_with(
        &broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new(),
    )
    .await;
    let refused = tokio::time::timeout(Duration::from_secs(3), async {
        async_nats::jetstream::new(capture)
            .publish("risk.book.figures", "{}".into())
            .await?
            .await
    })
    .await;
    assert!(
        !matches!(refused, Ok(Ok(_))),
        "capture's risk message was acknowledged: {refused:?}"
    );
    let mut stream = async_nats::jetstream::new(admin)
        .get_stream(streams::RISK_STREAM)
        .await
        .unwrap();
    assert_eq!(stream.info().await.unwrap().state.messages, 0);
}
