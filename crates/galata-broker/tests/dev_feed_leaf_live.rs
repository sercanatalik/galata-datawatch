//! **The development feed on two real brokers** (`feed-dev-from-production-markets`):
//! a production broker listens for leaf nodes, with the generated table
//! (where `dev-feed` is admitted on the leaf port alone), and a development
//! broker dials it as `dev-feed`. What crosses the link is what
//! the servers do, so it is shown on running servers, never read off a
//! rendered file (`grants::rule`).
//!
//! - production's market data, listings and each venue's capture status reach
//!   development, and land in development's own streams;
//! - production's other status does not;
//! - nothing published on development reaches production;
//! - neither side's JetStream is reachable across the link.

mod support;

use std::time::Duration;

use futures_util::StreamExt;
use galata_broker::grants::DEV_FEED;
use galata_broker::streams;
use galata_broker::{BUS_ADMIN, BUS_ADMIN_INBOX};
use support::{Broker, TEST_ANY, connect, connect_with, free_port, password};

/// Production, listening for the leaf with the generated fragment, and
/// development, dialling it as `dev-feed`, each in a JetStream domain of its
/// own and with its streams applied, as a deployment's start applies them.
async fn linked() -> (Broker, Broker) {
    let leaf_port = free_port();
    let production = Broker::start_with(
        "  domain: production",
        &format!("leafnodes {{\n  listen: 127.0.0.1:{leaf_port}\n}}"),
        &[],
    );
    let development = Broker::start_with(
        "  domain: development",
        &format!(
            "leafnodes {{\n  remotes: [ {{ url: \"nats-leaf://{DEV_FEED}:{}@127.0.0.1:{leaf_port}\" }} ]\n}}",
            password(DEV_FEED)
        ),
        &[],
    );
    for broker in [&production, &development] {
        let admin = connect_with(
            broker,
            BUS_ADMIN,
            async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
        )
        .await;
        streams::apply(&admin).await;
    }
    // The leaf connects and propagates development's interest.
    tokio::time::sleep(Duration::from_secs(2)).await;
    (production, development)
}

/// Whether `subject` published on `from` is heard on `on` within a second.
async fn crosses(from: &Broker, on: &Broker, subject: &str) -> bool {
    let listener = connect(on, TEST_ANY).await;
    let mut heard = listener
        .subscribe(subject.to_string())
        .await
        .expect("subscribe");
    listener.flush().await.expect("flush");
    tokio::time::sleep(Duration::from_millis(500)).await;
    let speaker = connect(from, TEST_ANY).await;
    speaker
        .publish(subject.to_string(), "x".into())
        .await
        .expect("publish");
    speaker.flush().await.expect("flush");
    tokio::time::timeout(Duration::from_secs(1), heard.next())
        .await
        .is_ok()
}

#[tokio::test]
async fn production_market_data_reaches_development() {
    let (production, development) = linked().await;
    assert!(crosses(&production, &development, "markets.hyperliquid.BTC.marks").await);
    assert!(crosses(&production, &development, "listings.hyperliquid.BTC").await);
    assert!(crosses(&production, &development, "status.hyperliquid").await);
}

#[tokio::test]
async fn production_s_other_status_stays_on_production() {
    let (production, development) = linked().await;
    assert!(!crosses(&production, &development, "status.exec-hyperliquid").await);
    assert!(
        !crosses(
            &production,
            &development,
            "accounts.hyperliquid.main.positions"
        )
        .await
    );
}

#[tokio::test]
async fn nothing_published_on_development_reaches_production() {
    let (production, development) = linked().await;
    for subject in [
        "paper.orders.dev",
        "exec.orders.hyperliquid.main",
        "accounts.hyperliquid.main.positions",
        "markets.hyperliquid.BTC.marks",
        "status.hyperliquid",
    ] {
        assert!(
            !crosses(&development, &production, subject).await,
            "{subject} crossed from development into production"
        );
    }
}

#[tokio::test]
async fn development_stores_production_s_prices_in_its_own_window() {
    let (production, development) = linked().await;
    let capture = connect(&production, TEST_ANY).await;
    capture
        .publish("markets.hyperliquid.BTC.marks", "a mark".into())
        .await
        .expect("publish");
    capture.flush().await.expect("flush");
    tokio::time::sleep(Duration::from_secs(1)).await;
    let reader = connect(&development, TEST_ANY).await;
    let js = async_nats::jetstream::new(reader);
    let mut window = js
        .get_stream(streams::MARKET_STREAM)
        .await
        .expect("development's market window");
    let info = window.info().await.expect("its info");
    assert_eq!(
        info.state.messages, 1,
        "development's window holds production's mark"
    );
}

#[tokio::test]
async fn neither_jetstream_is_reachable_across_the_link() {
    let (production, development) = linked().await;
    let client = connect(&development, TEST_ANY).await;
    let asked = client
        .request(
            "$JS.production.API.STREAM.INFO.MARKETS".to_string(),
            "".into(),
        )
        .await;
    assert!(
        asked.is_err(),
        "development reached production's stream API: {asked:?}"
    );
    let client = connect(&production, TEST_ANY).await;
    let asked = client
        .request(
            "$JS.development.API.STREAM.INFO.MARKETS".to_string(),
            "".into(),
        )
        .await;
    assert!(
        asked.is_err(),
        "production reached development's stream API: {asked:?}"
    );
}

#[tokio::test]
async fn the_leaf_identity_cannot_connect_as_a_client() {
    let (production, _development) = linked().await;
    let refused = async_nats::ConnectOptions::new()
        .user_and_password(DEV_FEED.to_string(), password(DEV_FEED))
        .connect(production.url())
        .await;
    assert!(
        refused.is_err(),
        "dev-feed connected to production as a client"
    );
}
