//! **A runner's windows outlive their consumers** (`runner-windows-recover`),
//! against a real `nats-server` with the generated table.
//!
//! On 2026-12-05 a restart of the deployment's broker ended the live algo's
//! market and account windows: their consumers were gone, the first pull
//! answered "consumer not found", and the readers returned. The runner ran on,
//! enabled and reporting, and placed nothing for a day and a half.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::time::Duration;

use async_nats::jetstream;
use futures_util::StreamExt;
use galata_algo::bus::{Resume, Window};
use galata_broker::streams::{self, ACCOUNT_STREAM};
use galata_broker::{BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_ALGOS, GALATA_ALGOS_INBOX};
use support::{Broker, TEST_CONSUMER, TEST_LEDGER, connect, connect_with};
use tokio::sync::mpsc;

/// The bus as a runner reaches it.
async fn as_algos(broker: &Broker) -> jetstream::Context {
    jetstream::new(
        connect_with(
            broker,
            GALATA_ALGOS,
            async_nats::ConnectOptions::new()
                .custom_inbox_prefix(GALATA_ALGOS_INBOX)
                .request_timeout(Some(Duration::from_secs(5))),
        )
        .await,
    )
}

async fn as_admin(broker: &Broker) -> async_nats::Client {
    connect_with(
        broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await
}

/// Publish one message as a ledger does, and wait until the broker has it.
async fn publish(broker: &Broker, subject: &str, body: &str) {
    let client = connect(broker, TEST_LEDGER).await;
    client
        .publish(subject.to_string(), body.to_string().into())
        .await
        .unwrap();
    client.flush().await.unwrap();
}

/// A window read in a task of its own, each message's body handed on.
fn follow(mut window: Window) -> mpsc::UnboundedReceiver<String> {
    let (tx, rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let message = window.next().await;
            if tx
                .send(String::from_utf8_lossy(&message.payload).into_owned())
                .is_err()
            {
                return;
            }
        }
    });
    rx
}

/// Until the account window has `n` consumers or more.
async fn consumers_at_least(admin: &async_nats::Client, n: usize) {
    let js = jetstream::new(admin.clone());
    for _ in 0..200 {
        if let Ok(mut stream) = js.get_stream(ACCOUNT_STREAM).await
            && let Ok(info) = stream.info().await
            && info.state.consumer_count >= n
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the account window never had {n} consumers");
}

async fn expect(rx: &mut mpsc::UnboundedReceiver<String>, want: &str, within: Duration) {
    let got = tokio::time::timeout(within, rx.recv())
        .await
        .unwrap_or_else(|_| panic!("{want} was not handed within {within:?}"))
        .expect("the window's task ended");
    assert_eq!(got, want);
}

async fn expect_nothing(rx: &mut mpsc::UnboundedReceiver<String>, within: Duration) {
    if let Ok(Some(got)) = tokio::time::timeout(within, rx.recv()).await {
        panic!("{got} was handed, and nothing should have been");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_window_outlives_a_restart_of_the_broker() {
    let broker = Broker::start();
    let admin = as_admin(&broker).await;
    streams::apply(&admin).await;
    let mut rx = follow(Window::new(
        as_algos(&broker).await,
        ACCOUNT_STREAM,
        vec!["accounts.paper.p1.>".into()],
        "the account window",
        Resume::Gapless,
    ));
    consumers_at_least(&admin, 1).await;
    publish(&broker, "accounts.paper.p1.fills", "before").await;
    expect(&mut rx, "before", Duration::from_secs(10)).await;

    // The deployment's broker restarted: its store kept, every consumer gone.
    let broker = broker.restart();
    publish(&broker, "accounts.paper.p1.fills", "after").await;
    expect(&mut rx, "after", Duration::from_secs(90)).await;
    // Once each: nothing handed before the restart comes again.
    expect_nothing(&mut rx, Duration::from_secs(3)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lost_consumer_hands_what_came_meanwhile_once_and_never_the_history() {
    let broker = Broker::start();
    let admin = as_admin(&broker).await;
    streams::apply(&admin).await;
    // History from before the window opened: never handed. A consumer made
    // again from a window that handed nothing starts at the stream's first
    // message where async-nats makes it.
    publish(&broker, "accounts.paper.p2.fills", "history").await;
    let mut rx = follow(Window::new(
        as_algos(&broker).await,
        ACCOUNT_STREAM,
        vec!["accounts.paper.p2.>".into()],
        "the account window",
        Resume::Gapless,
    ));
    consumers_at_least(&admin, 1).await;

    // The window's consumer is lost, and two fills arrive before it is back.
    let js = jetstream::new(connect(&broker, TEST_CONSUMER).await);
    let stream = js.get_stream(ACCOUNT_STREAM).await.unwrap();
    let names: Vec<String> = tokio::time::timeout(
        Duration::from_secs(10),
        stream.consumer_names().take(10).collect::<Vec<_>>(),
    )
    .await
    .expect("the consumers were listed")
    .into_iter()
    .collect::<Result<_, _>>()
    .expect("each consumer's name");
    assert!(!names.is_empty(), "the window has a consumer");
    for name in &names {
        stream.delete_consumer(name).await.unwrap();
    }
    publish(&broker, "accounts.paper.p2.fills", "one").await;
    publish(&broker, "accounts.paper.p2.fills", "two").await;

    expect(&mut rx, "one", Duration::from_secs(90)).await;
    expect(&mut rx, "two", Duration::from_secs(10)).await;
    expect_nothing(&mut rx, Duration::from_secs(3)).await;
}
