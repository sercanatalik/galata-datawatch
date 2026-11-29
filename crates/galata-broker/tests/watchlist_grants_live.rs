//! The watchlist bucket and the listings stream (`dynamic-watchlist-on-bus`),
//! held by a real `nats-server` running the generated table (tests/support):
//! galata-markets alone writes the watchlist, each capture watches it and
//! publishes its own venue's listings, and nobody empties either.

mod support;

use std::time::Duration;

use futures_util::StreamExt;
use galata_broker::streams::{self, Applied};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, capture_inbox,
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

async fn applied(broker: &Broker) {
    let outcomes = streams::apply(&admin(broker).await).await;
    assert!(
        outcomes.iter().all(|o| matches!(o, Applied::Held { .. })),
        "{outcomes:?}"
    );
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

async fn capture(broker: &Broker, venue: &str) -> async_nats::Client {
    connect_with(
        broker,
        &format!("datawatch-{venue}"),
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(capture_inbox(venue))
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await
}

async fn bucket(client: &async_nats::Client) -> async_nats::jetstream::kv::Store {
    async_nats::jetstream::new(client.clone())
        .get_key_value(streams::WATCHLIST_BUCKET)
        .await
        .expect("the bucket opens")
}

#[tokio::test]
async fn a_first_start_creates_the_bucket_and_the_listings_stream() {
    let broker = Broker::start();
    applied(&broker).await;
    let admin = admin(&broker).await;
    assert!(
        streams::held(&admin, streams::LISTINGS_STREAM)
            .await
            .is_some()
    );
    assert!(
        streams::held(&admin, streams::WATCHLIST_STREAM)
            .await
            .is_some()
    );
}

#[tokio::test]
async fn galata_markets_writes_an_entry_and_a_restart_keeps_it() {
    let scratch = tempfile::tempdir().unwrap();
    let broker = Broker::start_in(scratch.path());
    applied(&broker).await;
    let kv = bucket(&markets(&broker).await).await;
    kv.put("hyperliquid.xyz.NVDA", "{}".into())
        .await
        .expect("galata-markets may put an entry");
    kv.put("hyperliquid.main.DOGE", "{}".into()).await.unwrap();
    kv.delete("hyperliquid.main.DOGE")
        .await
        .expect("and delete one");
    broker.stop();

    let broker = Broker::start_in(scratch.path());
    applied(&broker).await;
    let kv = bucket(&markets(&broker).await).await;
    assert!(kv.get("hyperliquid.xyz.NVDA").await.unwrap().is_some());
    assert!(kv.get("hyperliquid.main.DOGE").await.unwrap().is_none());
    // The removal is traceable: added, then deleted.
    let history: Vec<_> = kv
        .history("hyperliquid.main.DOGE")
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    assert_eq!(history.len(), 2, "{history:?}");
}

#[tokio::test]
async fn galata_markets_cannot_empty_the_bucket_or_publish_a_listing() {
    let broker = Broker::start();
    applied(&broker).await;
    let client = markets(&broker).await;
    let jetstream = async_nats::jetstream::new(client.clone());
    let stream = jetstream
        .get_stream(streams::WATCHLIST_STREAM)
        .await
        .unwrap();
    assert!(
        stream.purge().await.is_err(),
        "purging the bucket is refused"
    );
    assert!(
        jetstream
            .delete_stream(streams::WATCHLIST_STREAM)
            .await
            .is_err(),
        "deleting the bucket is refused"
    );
    assert!(
        jetstream
            .publish("listings.hyperliquid.main", "{}".into())
            .await
            .unwrap()
            .await
            .is_err(),
        "a listing from galata-markets is refused"
    );
}

#[tokio::test]
async fn a_capture_watches_the_bucket_and_cannot_write_it() {
    let broker = Broker::start();
    applied(&broker).await;
    let writer = bucket(&markets(&broker).await).await;
    writer
        .put("hyperliquid.main.BTC", "{}".into())
        .await
        .unwrap();

    let reader = capture(&broker, "hyperliquid").await;
    let kv = bucket(&reader).await;
    let mut watch = kv
        .watch_with_history("hyperliquid.>")
        .await
        .expect("a capture may watch");
    let first = tokio::time::timeout(Duration::from_secs(5), watch.next())
        .await
        .expect("the entry")
        .unwrap()
        .unwrap();
    assert_eq!(first.key, "hyperliquid.main.BTC");
    writer
        .put("hyperliquid.xyz.NVDA", "{}".into())
        .await
        .unwrap();
    let next = tokio::time::timeout(Duration::from_secs(5), watch.next())
        .await
        .expect("then each change")
        .unwrap()
        .unwrap();
    assert_eq!(next.key, "hyperliquid.xyz.NVDA");

    assert!(
        kv.put("hyperliquid.main.SOL", "{}".into()).await.is_err(),
        "a capture's put is refused"
    );
}

#[tokio::test]
async fn a_capture_publishes_its_own_listings_and_not_another_venues() {
    let broker = Broker::start();
    applied(&broker).await;
    let derive = async_nats::jetstream::new(capture(&broker, "derive-xyz").await);
    let ack = derive
        .publish("listings.derive-xyz.BTC", "{}".into())
        .await
        .unwrap()
        .await
        .expect("its own listing is stored");
    assert_eq!(ack.stream, streams::LISTINGS_STREAM);
    assert!(
        derive
            .publish("listings.hyperliquid.main", "{}".into())
            .await
            .unwrap()
            .await
            .is_err(),
        "another venue's listing is refused"
    );
}

// ---- the venue's watch (`venue-instrument-set`) ---------------------------

fn entry(venue: &str, dex: Option<&str>, ticker: &str) -> galata_wire::watchlist::Entry {
    galata_wire::watchlist::Entry {
        venue: venue.into(),
        dex: dex.map(str::to_string),
        ticker: ticker.into(),
        venue_name: ticker.into(),
        contract: galata_wire::watchlist::Contract::Perpetual,
        added_at_micros: 1,
        added_by: "operator".into(),
    }
}

async fn put(kv: &async_nats::jetstream::kv::Store, e: &galata_wire::watchlist::Entry) {
    kv.put(e.key(), serde_json::to_vec(e).unwrap().into())
        .await
        .unwrap();
}

async fn watch(broker: &Broker, venue: &str) -> galata_broker::WatchlistWatch {
    let identity = galata_broker::BrokerIdentity::new(
        format!("datawatch-{venue}"),
        support::password(&format!("datawatch-{venue}")),
        "UNUSED",
    );
    galata_broker::WatchlistWatch::open(&broker.url(), &identity, &capture_inbox(venue), venue)
        .await
        .expect("a capture may watch its venue's keys")
}

async fn next(w: &mut galata_broker::WatchlistWatch) -> galata_wire::watchlist::Change {
    tokio::time::timeout(Duration::from_secs(5), w.next())
        .await
        .expect("a change within five seconds")
        .expect("the watch goes on")
}

#[tokio::test]
async fn a_venue_with_no_entries_has_an_empty_snapshot_at_once() {
    use galata_wire::watchlist::Change;
    let broker = Broker::start();
    applied(&broker).await;
    // Another venue's entry is not this one's.
    put(
        &bucket(&markets(&broker).await).await,
        &entry("derive-xyz", None, "X"),
    )
    .await;
    let mut w = watch(&broker, "hyperliquid").await;
    assert_eq!(next(&mut w).await, Change::Snapshot(Vec::new()));
}

#[tokio::test]
async fn the_snapshot_is_the_whole_list_then_each_change_follows() {
    use galata_wire::watchlist::Change;
    let broker = Broker::start();
    applied(&broker).await;
    let kv = bucket(&markets(&broker).await).await;
    let nvda = entry("hyperliquid", Some("xyz"), "NVDA");
    let doge = entry("hyperliquid", None, "DOGE");
    put(&kv, &nvda).await;
    put(&kv, &doge).await;
    kv.delete(doge.key()).await.unwrap();

    let mut w = watch(&broker, "hyperliquid").await;
    assert_eq!(
        next(&mut w).await,
        Change::Snapshot(vec![nvda.clone()]),
        "DOGE was removed"
    );

    let sol = entry("hyperliquid", None, "SOL");
    put(&kv, &sol).await;
    assert_eq!(next(&mut w).await, Change::Put(sol.clone()));
    kv.delete(nvda.key()).await.unwrap();
    assert_eq!(next(&mut w).await, Change::Delete(nvda.key()));
    kv.put("hyperliquid.main.BAD", "not json".into())
        .await
        .unwrap();
    assert!(
        matches!(next(&mut w).await, Change::Malformed { key, .. } if key == "hyperliquid.main.BAD")
    );
}
