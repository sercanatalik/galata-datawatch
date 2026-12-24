//! galata-paper on a real `nats-server` (tests/support): an order placed on
//! the paper order stream fills against the market window, every output is
//! on the account stream exactly once, through a broker outage, and the
//! projection is written (`add-paper-trading`, task 3.3).

mod support;

use std::collections::BTreeSet;
use std::str::FromStr;
use std::time::Duration;

use async_nats::jetstream::{self, consumer::DeliverPolicy, consumer::pull::OrderedConfig};
use futures_util::StreamExt;
use galata_broker::streams;
use galata_broker::{BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, Subject};
use galata_paper::core::Config;
use galata_paper::core::command::{Command, Message, OrderType, Place, SCHEMA, TimeInForce};
use galata_paper::run::{Settings, run};
use galata_wire::{Account, Envelope, Event, Instrument, Num, Quote, Side, Ticker, Trade, Venue};
use support::{Broker, connect, connect_with};

const T0: i64 = 1_800_000_000_000_000;

fn n(v: &str) -> Num {
    Num::from_str(v).unwrap()
}

fn btc(at: i64, event: Event) -> Envelope {
    let mut e = Envelope::new(
        Venue::new("hyperliquid").unwrap(),
        Ticker::new("BTC").unwrap(),
        Some(at),
        at,
        event,
    );
    e.seq = 1;
    e
}

fn instrument(at: i64) -> Envelope {
    btc(
        at,
        Event::Instrument(Instrument {
            tick_size: n("0.1"),
            lot_size: n("0.001"),
            min_size: n("0.001"),
            contract_type: "perp".into(),
            base: "BTC".into(),
            quote: "USDC".into(),
            hours: "24/7".into(),
            active: true,
            venue_index: None,
            ui_multiplier: None,
            observed_at: at,
            strike: None,
            expiry_micros: None,
            right: None,
            venue_symbol: None,
            dex: None,
            price_figures: None,
            min_notional: None,
            max_leverage: Some(40),
            isolated_only: None,
            asset_class: None,
            asset_class_source: None,
        }),
    )
}

fn quote(at: i64) -> Envelope {
    btc(
        at,
        Event::Quote(Quote {
            bid_px: Some(n("100")),
            ask_px: Some(n("101")),
            bid_sz: Some(n("10")),
            ask_sz: Some(n("10")),
            bid_spread: None,
            ask_spread: None,
        }),
    )
}

fn trade(at: i64, price: &str) -> Envelope {
    btc(
        at,
        Event::Trade(Trade {
            price: n(price),
            size: n("5"),
            aggressor: Side::Ask,
            trade_id: None,
        }),
    )
}

async fn capture(broker: &Broker, envelopes: &[Envelope]) {
    let client = connect(broker, "datawatch-hyperliquid").await;
    for e in envelopes {
        let subject = Subject::of(e).unwrap();
        client
            .publish(
                subject.as_str().to_string(),
                galata_broker::encode(e).unwrap().into(),
            )
            .await
            .unwrap();
    }
    client.flush().await.unwrap();
}

async fn place(broker: &Broker, seq_hint: &str, at: i64, command: Command) {
    let markets = connect_with(
        broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_MARKETS_INBOX),
    )
    .await;
    let message = Message {
        schema: SCHEMA,
        alias: Account::new("alpha").unwrap(),
        client: "operator".into(),
        received_micros: at,
        command,
    };
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", seq_hint);
    jetstream::new(markets)
        .publish_with_headers(
            "paper.orders.alpha",
            headers,
            serde_json::to_vec(&message).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("the paper order is stored");
}

fn order(id: &str, limit: Option<&str>) -> Command {
    Command::Place(Place {
        order_id: id.into(),
        client_order_id: format!("c-{id}"),
        venue: Venue::new("hyperliquid").unwrap(),
        ticker: Ticker::new("BTC").unwrap(),
        side: Side::Bid,
        size: n("1"),
        order_type: if limit.is_some() {
            OrderType::Limit
        } else {
            OrderType::Market
        },
        limit_price: limit.map(n),
        time_in_force: TimeInForce::Gtc,
        reduce_only: false,
        strategy: "hyperliquid".into(),
    })
}

/// Every paper message on the account stream: its id and its kind.
async fn published(broker: &Broker) -> Vec<(String, String)> {
    let markets = connect_with(
        broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;
    let js = jetstream::new(markets);
    let mut stream = js.get_stream(streams::ACCOUNT_STREAM).await.unwrap();
    let held = stream.info().await.unwrap().state.messages;
    let mut messages = stream
        .create_consumer(OrderedConfig {
            filter_subject: "accounts.paper.>".into(),
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .unwrap()
        .messages()
        .await
        .unwrap();
    let mut out = Vec::new();
    for _ in 0..held {
        let Ok(Some(Ok(m))) = tokio::time::timeout(Duration::from_secs(2), messages.next()).await
        else {
            break;
        };
        let id = m
            .headers
            .as_ref()
            .and_then(|h| h.get("Nats-Msg-Id"))
            .map(|v| v.to_string())
            .unwrap_or_default();
        out.push((id, m.subject.to_string()));
    }
    out
}

async fn until(
    broker: &Broker,
    what: &str,
    f: impl Fn(&[(String, String)]) -> bool,
) -> Vec<(String, String)> {
    for _ in 0..300 {
        let seen = published(broker).await;
        if f(&seen) {
            return seen;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("never saw {what}: {:?}", published(broker).await);
}

fn fills(seen: &[(String, String)]) -> usize {
    seen.iter().filter(|(_, s)| s.ends_with(".fills")).count()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paper_order_fills_and_is_published_once_through_a_broker_outage() {
    outage(false).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn idle_reconnect_restores_readiness_and_the_order_reader() {
    outage(true).await;
}

async fn outage(idle: bool) {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("galata_paper=debug,async_nats=warn")
        .with_test_writer()
        .try_init();
    let dir = tempfile::tempdir().unwrap();
    let broker_dir = dir.path().join("broker");
    std::fs::create_dir_all(&broker_dir).unwrap();
    let broker = Broker::start_in(&broker_dir);
    let port = broker.port;
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    capture(&broker, &[instrument(T0), quote(T0 + 1)]).await;

    let settings = Settings {
        broker_url: broker.url(),
        password: support::password("paper"),
        root: dir.path().join("paper"),
        tape: dir.path().join("paper-tape"),
        status: Some(dir.path().to_path_buf()),
        config: Config::default(),
        checkpoint_micros: 600_000_000,
        projection_every: Duration::from_millis(500),
    };
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(run(settings.clone(), async {
        let _ = stop_rx.await;
    }));

    place(&broker, "1", T0 + 2, Command::Create { cash: n("100000") }).await;
    place(&broker, "2", T0 + 3, order("a", None)).await;
    until(&broker, "the market order's fill", |s| fills(s) == 1).await;
    place(&broker, "3", T0 + 4, order("b", Some("100.5"))).await;
    until(&broker, "the limit resting", |s| {
        s.iter()
            .filter(|(_, x)| x.ends_with(".order_updates"))
            .count()
            >= 3
    })
    .await;

    let readiness = |expected: bool, min_order: u64| {
        let report = dir.path().join("paper.json");
        async move {
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let state: serde_json::Value =
                        serde_json::from_slice(&std::fs::read(&report).unwrap()).unwrap();
                    if state["caught_up"] == expected
                        && state["order_seq"].as_u64().unwrap() >= min_order
                        && state["unpublished"] == 0
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("paper readiness must follow the connection");
        }
    };
    // The broker goes down, and comes back on the same port with its store.
    // Isolate the idle reader case from outstanding publisher acknowledgements.
    if idle {
        readiness(true, 3).await;
    }
    broker.stop();
    if idle {
        readiness(false, 3).await;
    } else {
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let broker = Broker::start_on(&broker_dir, port);
    // An idle market must not keep the new command reader waiting.
    if idle {
        readiness(true, 3).await;
        place(&broker, "4", T0 + 5, order("c", Some("90"))).await;
        until(&broker, "the post-reconnect order resting", |s| {
            s.iter()
                .filter(|(_, x)| x.ends_with(".order_updates"))
                .count()
                >= 4
        })
        .await;
    } else {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
    // A public trade through only the first resting limit.
    capture(&broker, &[quote(T0 + 6), trade(T0 + 7, "100")]).await;
    let seen = until(&broker, "the limit's fill", |s| fills(s) == 2).await;

    // Every output once, numbered without a hole.
    let ids: Vec<u64> = seen
        .iter()
        .map(|(id, _)| id.strip_prefix("paper-").unwrap().parse().unwrap())
        .collect();
    let distinct: BTreeSet<u64> = ids.iter().copied().collect();
    assert_eq!(
        distinct.len(),
        ids.len(),
        "nothing published twice: {ids:?}"
    );
    assert_eq!(
        distinct.into_iter().collect::<Vec<_>>(),
        (1..=ids.len() as u64).collect::<Vec<_>>(),
        "nothing missed"
    );

    tokio::time::sleep(Duration::from_secs(1)).await;
    let _ = stop_tx.send(());
    service.await.unwrap().expect("it stops cleanly");
    let fills_file = dir
        .path()
        .join("paper-tape/venue=paper/account=alpha/kind=fills/rows.parquet");
    assert!(fills_file.is_file(), "the projection holds the fills");
    // Its report, for the deployment's health: caught up, everything
    // acknowledged.
    let report: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("paper.json")).unwrap()).unwrap();
    assert_eq!(report["caught_up"], true);
    assert_eq!(report["unpublished"], 0);
    assert_eq!(report["accounts"], 1);
    // The ledger's own reader finds the paper account's newest positions: two
    // fills of one BTC.
    let (_, rows) = galata_datawatch::ledger::project::newest(
        &dir.path().join("paper-tape"),
        "paper",
        "alpha",
        galata_wire::Kind::Positions,
    )
    .unwrap()
    .expect("a positions set");
    assert_eq!(rows.num_rows(), 1);
    let size = rows
        .column_by_name("size")
        .unwrap()
        .as_any()
        .downcast_ref::<arrow::array::Decimal128Array>()
        .unwrap()
        .value_as_string(0);
    assert_eq!(Num::from_str(&size).unwrap(), n("2"));
}
