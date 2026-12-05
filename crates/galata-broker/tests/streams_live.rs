//! The stream table, applied to a real `nats-server` (tests/support).

mod support;

use std::time::Duration;

use galata_broker::streams::{self, Applied};
use galata_broker::{BUS_ADMIN, BUS_ADMIN_INBOX};
use support::{Broker, connect, connect_with};

async fn admin(broker: &Broker) -> async_nats::Client {
    connect_with(
        broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await
}

/// A stream's messages, once the broker has stored what was sent.
async fn messages_settle(client: &async_nats::Client, stream: &str, want: u64) -> u64 {
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut seen = 0;
    for _ in 0..50 {
        let mut handle = jetstream
            .get_stream(stream)
            .await
            .expect("the stream exists");
        seen = handle.info().await.expect("its info").state.messages;
        if seen == want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    seen
}

#[tokio::test]
async fn a_first_apply_creates_every_stream_as_declared() {
    let broker = Broker::start();
    let client = admin(&broker).await;
    let outcomes = streams::apply(&client).await;
    assert_eq!(outcomes.len(), streams::table().len(), "{outcomes:?}");
    assert!(
        outcomes
            .iter()
            .all(|o| matches!(o, Applied::Held { messages: 0, .. })),
        "{outcomes:?}"
    );

    let jetstream = async_nats::jetstream::new(client.clone());
    for declared in streams::table() {
        let mut stream = jetstream.get_stream(declared.name).await.unwrap();
        let config = stream.info().await.unwrap().config.clone();
        assert_eq!(config.subjects, declared.subjects, "{}", declared.name);
        assert_eq!(config.max_age, declared.max_age, "{}", declared.name);
        assert_eq!(config.max_bytes, declared.max_bytes, "{}", declared.name);
        assert_eq!(
            config.max_messages_per_subject, declared.max_messages_per_subject,
            "{}",
            declared.name
        );
    }
}

#[tokio::test]
async fn a_changed_retention_is_applied_with_nothing_lost() {
    let broker = Broker::start();
    let client = admin(&broker).await;
    let jetstream = async_nats::jetstream::new(client.clone());

    // As an older table had it: one hour.
    let mut older = streams::table()
        .into_iter()
        .find(|s| s.name == "MARKETS")
        .unwrap();
    older.max_age = Duration::from_secs(3_600);
    jetstream.create_stream(older.config()).await.unwrap();

    let capture = connect(&broker, "datawatch-hyperliquid").await;
    for n in 0..5 {
        capture
            .publish("markets.hyperliquid.BTC.quotes", format!("{n}").into())
            .await
            .unwrap();
    }
    capture.flush().await.unwrap();
    assert_eq!(messages_settle(&client, "MARKETS", 5).await, 5);

    let outcomes = streams::apply(&client).await;
    assert!(
        outcomes.iter().any(|o| matches!(
            o,
            Applied::Held {
                name: "MARKETS",
                messages: 5,
                ..
            }
        )),
        "{outcomes:?}"
    );
    let mut markets = jetstream.get_stream("MARKETS").await.unwrap();
    assert_eq!(
        markets.info().await.unwrap().config.max_age,
        streams::MARKET_WINDOW,
        "the window is the table's two hours now"
    );
}

/// **A full account stream still stores and acknowledges** (`cap-bus-streams`):
/// at its byte cap the broker removes the oldest messages, never refuses the
/// newest, and an update that lowers the cap trims what is already held.
#[tokio::test]
async fn an_account_stream_at_its_cap_stores_the_newest_and_drops_the_oldest() {
    const CAP: i64 = 64 * 1024;
    let broker = Broker::start();
    let client = admin(&broker).await;
    let jetstream = async_nats::jetstream::new(client.clone());
    let mut accounts = streams::table()
        .into_iter()
        .find(|s| s.name == "ACCOUNTS")
        .unwrap();
    accounts.max_bytes = -1;
    jetstream.create_stream(accounts.config()).await.unwrap();

    let ledger = async_nats::jetstream::new(
        connect_with(
            &broker,
            &galata_broker::ledger_identity("hyperliquid"),
            async_nats::ConnectOptions::new()
                .custom_inbox_prefix(galata_broker::ledger_inbox("hyperliquid")),
        )
        .await,
    );
    let body = vec![b'x'; 4096];
    let publish = async |n: usize| {
        ledger
            .publish("accounts.hyperliquid.acct.margin", body.clone().into())
            .await
            .unwrap_or_else(|e| panic!("publish {n}: {e}"))
            .await
            .unwrap_or_else(|e| panic!("acknowledgement {n}: {e}"))
            .sequence
    };
    for n in 0..40 {
        publish(n).await;
    }
    let mut stream = jetstream.get_stream("ACCOUNTS").await.unwrap();
    assert!(
        stream.info().await.unwrap().state.bytes > CAP as u64,
        "held uncapped"
    );

    // Lowering the cap trims what is held, the oldest first.
    accounts.max_bytes = CAP;
    jetstream.update_stream(accounts.config()).await.unwrap();
    let state = stream.info().await.unwrap().state.clone();
    assert!(state.bytes <= CAP as u64, "{state:?}");
    assert!(state.first_sequence > 1, "the oldest removed: {state:?}");
    assert_eq!(state.last_sequence, 40, "the newest kept: {state:?}");

    // At the cap, each new message is stored and acknowledged.
    for n in 40..80 {
        assert_eq!(publish(n).await, n as u64 + 1);
    }
    let state = stream.info().await.unwrap().state.clone();
    assert!(state.bytes <= CAP as u64, "{state:?}");
    assert_eq!(state.last_sequence, 80, "{state:?}");
}
