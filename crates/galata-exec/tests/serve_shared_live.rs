//! galata-exec serving a **shared account** against a real `nats-server`
//! running the generated table, and a stand-in venue
//! (`add-exec-shared-accounts`, task 3.7): the master, which the owner also
//! trades by hand, beside an algo account.
//!
//! ```text
//!   markets --exec.orders.hyperliquid.acct--> galata-exec --> stand-in venue
//!                                                |              (no vault)
//!                                                v
//!   strategies.hyperliquid.acct.client-mcp.{order_updates,fills,
//!                                           open_orders,refusals}
//! ```
//!
//! What became of a client's orders is read from those four subjects, and
//! from nowhere else: nothing is published under the strategy an order names.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::str::FromStr;
use std::time::Duration;

use galata_broker::streams::{self, exec_orders_subject};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_EXEC, GALATA_EXEC_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX,
};
use galata_exec::accounts::Resolved;
use galata_exec::bus::{Serving, WalletCheck, serve};
use galata_exec::exec::{Assets, Exec};
use galata_exec::sign::{Address, ApiKey, Network};
use galata_exec::standin::Standin;
use galata_exec::venue::{Signer, now_ms};
use galata_wire::algo_id::AlgoId;
use galata_wire::client_id::ClientId;
use galata_wire::exec::{Command, Message, Place, SCHEMA, TimeInForce, Trigger, TriggerKind};
use galata_wire::shared::{ClientTable, Shared, Written};
use galata_wire::{Account, Side, Ticker, Venue};
use support::{Broker, connect_with};

const SUB: &str = "0x2222222222222222222222222222222222222222";
const MASTER: &str = "0x1111111111111111111111111111111111111111";
/// The strategy the client's orders name: never where their outcomes go.
const NAMED: &str = "hyperliquid";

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

/// The venue client id of `mcp`'s order `order`.
fn mine(order: &str) -> String {
    ClientId::derive(1, order).unwrap().to_cloid()
}

/// A limit buy of `mcp`'s on the shared master.
fn from_client(order: &str, size: &str) -> Message {
    Message {
        schema: SCHEMA,
        venue: Venue::new("hyperliquid").unwrap(),
        alias: Account::new("acct").unwrap(),
        algo: String::new(),
        client: Some("mcp".into()),
        strategy: NAMED.into(),
        // Fresh: one that waited past `COMMAND_STALE` adds no order.
        received_micros: (now_ms() * 1_000) as i64,
        command: Command::Place(Place {
            cloid: mine(order),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Bid,
            size: rust_decimal::Decimal::from_str(size).unwrap(),
            price: rust_decimal::Decimal::from_str("41000").unwrap(),
            time_in_force: TimeInForce::Gtc,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: None,
        }),
    }
}

/// An algo's order on the algo account beside it.
fn from_algo(seq: u64) -> Message {
    Message {
        alias: Account::new("acct_s1").unwrap(),
        algo: "a1".into(),
        client: None,
        strategy: "s1".into(),
        command: Command::Place(Place {
            cloid: AlgoId {
                number: 7,
                run: 1,
                seq,
            }
            .to_cloid(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Bid,
            size: rust_decimal::Decimal::from_str("0.001").unwrap(),
            price: rust_decimal::Decimal::from_str("41000").unwrap(),
            time_in_force: TimeInForce::Alo,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: None,
        }),
        ..from_client("unused", "0.001")
    }
}

async fn publish(markets: &async_nats::Client, message: &Message, id: &str) {
    let mut headers = async_nats::HeaderMap::new();
    headers.insert("Nats-Msg-Id", id);
    async_nats::jetstream::new(markets.clone())
        .publish_with_headers(
            exec_orders_subject("hyperliquid", message.alias.as_str()),
            headers,
            serde_json::to_vec(message).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
}

fn rules() -> Shared {
    let table = ClientTable {
        accounts: vec!["acct".into()],
        order_usd: Some("1000".into()),
        instrument_usd: Some("5000".into()),
        twap_usd: Some("3000".into()),
        price_band_pct: Written::Whole(5),
        orders_per_minute: 10,
    };
    Shared::resolve(
        "hyperliquid",
        &["acct_s1".to_string()],
        &["acct".to_string()],
        &BTreeMap::from([("mcp".to_string(), table)]),
    )
    .unwrap()
}

/// Serve the algo account and the shared master until the sender is used.
async fn start(
    broker: &Broker,
    venue: &Standin,
    status: &std::path::Path,
) -> tokio::sync::oneshot::Sender<()> {
    let accounts = Resolved(BTreeMap::from([
        ("acct_s1".to_string(), Address::parse(SUB).unwrap()),
        ("acct".to_string(), Address::parse(MASTER).unwrap()),
    ]));
    let assets = Assets::load(venue, &[]).await.unwrap();
    let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
    let agent = signer.address();
    venue.with(|s| {
        s.master = Some(MASTER.into());
        s.agents = vec![(
            agent.text(),
            "galata-exec".into(),
            now_ms() + 86_400_000 * 100,
        )]
    });
    let mut exec = Exec::new("hyperliquid", venue.clone(), signer, accounts, assets, 0.9);
    exec.set_shared(rules(), Some("acct"));
    let trusted = serde_json::json!({
        "stream_connected": true, "events": {"fills": {"reach": "unknown"}}});
    std::fs::write(
        status.join("ledger-hyperliquid.json"),
        // The master's fills read `lost`, as a master traded by hand for
        // years does: not asked of a shared account.
        serde_json::to_vec(
            &serde_json::json!({"accounts": {"acct_s1": trusted, "acct": {
            "stream_connected": true, "events": {"fills": {"reach": "lost"}}}}}),
        )
        .unwrap(),
    )
    .unwrap();
    let client = as_identity(broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let (venue, status) = (venue.clone(), status.to_path_buf());
    tokio::spawn(async move {
        let result = serve(
            exec,
            &venue,
            client,
            Serving {
                venue: "hyperliquid".into(),
                aliases: vec!["acct_s1".into(), "acct".into()],
                status,
                wallet: WalletCheck {
                    master: Address::parse(MASTER).unwrap(),
                    agent,
                    warn_days: 14,
                },
                books_from_ms: None,
                adopt_after_ms: 0,
                journal_placements: true,
            },
            async {
                let _ = stopped.await;
            },
        )
        .await;
        if let Err(e) = result {
            panic!("galata-exec stopped: {e}");
        }
    });
    stop
}

async fn assert_journaled(broker: &Broker, id: &str) {
    let exec = as_identity(broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = format!("v1.hyperliquid.acct.{}", mine(id).as_str());
    until_async("durable shared placement result", || async {
        kv.get(&key).await.unwrap().is_some_and(|bytes| {
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["body"]["state"] == "sent"
        })
    })
    .await;
}

async fn until(what: &str, ok: impl Fn() -> bool) {
    for _ in 0..300 {
        if ok() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never: {what}");
}

async fn until_async<F, Fut>(what: &str, ok: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    for _ in 0..200 {
        if ok().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("never: {what}");
}

/// The ledger publishing one of the shared master's messages.
async fn ledger(broker: &Broker, event: galata_wire::Event) {
    let js = async_nats::jetstream::new(support::connect(broker, support::TEST_LEDGER).await);
    let at = (now_ms() * 1_000) as i64;
    let envelope = galata_wire::Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        Account::new("acct").unwrap(),
        Some(at),
        at,
        event,
    );
    let subject = format!("accounts.hyperliquid.acct.{}", envelope.kind().as_str());
    js.publish(subject, galata_broker::encode(&envelope).unwrap().into())
        .await
        .unwrap()
        .await
        .expect("stored");
}

fn fill_event(order: &str, trade: &str, side: &str, size: &str) -> galata_wire::Event {
    galata_wire::Event::Fill(
        serde_json::from_value(serde_json::json!({
            "market": "BTC", "side": side, "price": "41000", "size": size,
            "fee": "0", "fee_token": "USDC", "order_id": order, "trade_id": trade,
        }))
        .unwrap(),
    )
}

fn positions_event(size: &str) -> galata_wire::Event {
    let position: galata_wire::Position =
        serde_json::from_value(serde_json::json!({"ticker": "BTC", "size": size})).unwrap();
    galata_wire::Event::StateSet(
        galata_wire::StateSet::of(
            galata_wire::Kind::Positions,
            vec![galata_wire::Event::Position(position)],
        )
        .unwrap(),
    )
}

fn open_order(order: &str, cloid: Option<&str>) -> galata_wire::Event {
    galata_wire::Event::Order(
        serde_json::from_value(serde_json::json!({
            "market": "BTC", "side": "bid", "order_id": order, "client_id": cloid,
            "order_type": "Limit", "remaining": "0.5", "limit_price": "39000",
        }))
        .unwrap(),
    )
}

/// The newest message under `name` on the shared master's window, as
/// galata-markets reads it for the client.
async fn newest(broker: &Broker, name: &str, kind: &str) -> Option<serde_json::Value> {
    let markets = as_identity(broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let message = async_nats::jetstream::new(markets)
        .get_stream(streams::STRATEGY_WINDOW_STREAM)
        .await
        .ok()?
        .get_last_raw_message_by_subject(&streams::strategy_subject(
            "hyperliquid",
            "acct",
            name,
            kind,
        ))
        .await
        .ok()?;
    serde_json::from_slice(&message.payload).ok()
}

fn orders_sent(venue: &Standin) -> Vec<serde_json::Value> {
    venue.with(|s| {
        s.sent
            .iter()
            .filter(|b| b["action"]["type"] == "order")
            .cloned()
            .collect()
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clients_orders_are_published_under_its_reserved_name_on_a_shared_master() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    async_nats::jetstream::new(markets.clone())
        .get_key_value(streams::ALGOS_BUCKET)
        .await
        .unwrap()
        .put(
            "a1",
            serde_json::to_vec(&serde_json::json!({
                "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s1",
                "number": 7, "enabled": true,
                "limits": {"order_usd": "1000000", "instrument_usd": "1000000",
                           "gross_usd": "1000000"},
            }))
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    // The owner's own trading, before galata-exec starts: a position opened
    // by hand, a resting limit order and a stop, and a client order an
    // earlier run left.
    venue.with(|s| {
        s.positions
            .insert(MASTER.into(), vec![("BTC".into(), "0.01".into())])
    });
    let desk_limit = venue.rest(MASTER, Some("0x9f3c00000000000000000000000000ab"));
    let desk_stop = venue.rest_stop(MASTER);
    venue.rest(MASTER, Some(&mine("left-over")));
    // And an order of a known algo's, from when the account was an algo
    // account: galata's too, by its number.
    let algos_own = AlgoId {
        number: 7,
        run: 1,
        seq: 9,
    }
    .to_cloid();
    venue.rest(MASTER, Some(&algos_own));

    let stop = start(&broker, &venue, status.path()).await;
    let report = || -> serde_json::Value {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    };
    // Rebuilt with no history read; the start cancel left the desk's orders.
    until("the shared account's position recorded", || {
        report()["accounts"]["acct"]["window_rebuilt"] == true
            && report()["accounts"]["acct"]["started_clean"] == true
    })
    .await;
    let left: Vec<u64> = venue.open_on(MASTER).iter().map(|o| o.oid).collect();
    assert_eq!(left, vec![desk_limit, desk_stop]);
    assert_eq!(report()["accounts"]["acct"]["kind"], "shared");
    assert_eq!(report()["accounts"]["acct_s1"]["kind"], "algo");

    // --- A placement: signed for the master, with no vault.
    publish(&markets, &from_client("o-1", "0.001"), "acct:mcp:o-1").await;
    until("the client's placement", || orders_sent(&venue).len() == 1).await;
    assert!(orders_sent(&venue)[0]["vaultAddress"].is_null());
    let oid = venue
        .open_on(MASTER)
        .iter()
        .find(|o| o.cloid.as_deref() == Some(mine("o-1").as_str()))
        .expect("resting on the master")
        .oid
        .to_string();
    until_async("the placement's order update", || async {
        newest(&broker, "client-mcp", "order_updates")
            .await
            .is_some_and(|u| u["cloid"] == mine("o-1").as_str())
    })
    .await;
    let update = newest(&broker, "client-mcp", "order_updates")
        .await
        .unwrap();
    assert_eq!(update["by"], "exec");
    assert_eq!(update["status"], "resting");
    assert_eq!(update["order_id"], oid.as_str(), "the venue's id of it");
    assert_eq!(update["coin"], "BTC");

    // An algo's order on the algo account beside it runs as before.
    publish(&markets, &from_algo(1), "acct_s1:place:1").await;
    until("the algo's placement", || orders_sent(&venue).len() == 2).await;
    assert_eq!(orders_sent(&venue)[1]["vaultAddress"], SUB);

    // --- A fill: the venue names the order by its own id alone.
    ledger(&broker, fill_event(&oid, "9001", "bid", "0.001")).await;
    until_async("the client's fill", || async {
        newest(&broker, "client-mcp", "fills")
            .await
            .is_some_and(|f| f["trade_id"] == "9001")
    })
    .await;
    assert_eq!(
        newest(&broker, "client-mcp", "fills").await.unwrap()["cloid"],
        mine("o-1").as_str()
    );
    // A fill placed by hand is the owner's: under no client's name.
    ledger(&broker, fill_event("777", "9002", "bid", "0.1")).await;
    // The venue holds what was held at start and both fills: no mismatch,
    // and no "no algo's fill" stated.
    ledger(&broker, positions_event("0.111")).await;
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(
        newest(&broker, "client-mcp", "fills").await.unwrap()["trade_id"],
        "9001",
        "the hand fill is not the client's"
    );
    assert_eq!(
        report()["accounts"]["acct"]["mismatched"],
        serde_json::json!([])
    );
    assert_eq!(
        report()["accounts"]["acct"]["no_algo_fills"],
        serde_json::json!({})
    );

    // --- The venue's own word on the client's order.
    ledger(
        &broker,
        galata_wire::Event::OrderUpdate(
            serde_json::from_value(serde_json::json!({
                "market": "BTC", "side": "bid", "order_id": oid, "client_id": mine("o-1"),
                "order_type": "Limit", "status": "filled",
            }))
            .unwrap(),
        ),
    )
    .await;
    until_async("the venue's order update", || async {
        newest(&broker, "client-mcp", "order_updates")
            .await
            .is_some_and(|u| u["by"] == "venue" && u["status"] == "filled")
    })
    .await;

    // --- A venue refusal.
    venue.with(|s| s.refusing = Some("Insufficient margin to place order.".into()));
    publish(&markets, &from_client("o-2", "0.001"), "acct:mcp:o-2").await;
    until_async("the venue's refusal", || async {
        newest(&broker, "client-mcp", "refusals")
            .await
            .is_some_and(|r| r["cloid"] == mine("o-2").as_str())
    })
    .await;
    let refusal = newest(&broker, "client-mcp", "refusals").await.unwrap();
    assert_eq!(refusal["by"], "venue");
    assert_eq!(refusal["reason"], "Insufficient margin to place order.");
    venue.with(|s| s.refusing = None);

    // --- A galata-exec refusal: 1 at 41,000 against an order limit of 1,000.
    let before = venue.with(|s| s.sent.len());
    publish(&markets, &from_client("o-3", "1"), "acct:mcp:o-3").await;
    until_async("galata-exec's refusal", || async {
        newest(&broker, "client-mcp", "refusals")
            .await
            .is_some_and(|r| r["cloid"] == mine("o-3").as_str())
    })
    .await;
    let refusal = newest(&broker, "client-mcp", "refusals").await.unwrap();
    assert_eq!(refusal["by"], "exec");
    assert!(
        refusal["reason"].as_str().unwrap().contains("order_usd"),
        "{refusal}"
    );
    assert_eq!(venue.with(|s| s.sent.len()), before, "nothing was signed");

    // --- Open orders: the client's alone, of the account's complete set.
    ledger(
        &broker,
        galata_wire::Event::StateSet(
            galata_wire::StateSet::of(
                galata_wire::Kind::Orders,
                vec![
                    open_order("601", Some(&mine("o-4"))),
                    open_order("602", Some("0x9f3c00000000000000000000000000ab")),
                    open_order("603", None),
                ],
            )
            .unwrap(),
        ),
    )
    .await;
    until_async("the client's open orders", || async {
        newest(&broker, "client-mcp", "open_orders")
            .await
            .is_some_and(|o| o["orders"].as_array().is_some_and(|a| a.len() == 1))
    })
    .await;
    let open = newest(&broker, "client-mcp", "open_orders").await.unwrap();
    assert_eq!(open["orders"][0]["cloid"], mine("o-4").as_str());
    assert_eq!(open["orders"][0]["order_id"], "601");

    // Nothing was published under the strategy the orders name: that is the
    // drill-down's, by the client id galata-markets stored.
    for kind in [
        "order_updates",
        "fills",
        "open_orders",
        "refusals",
        "positions",
    ] {
        assert!(
            newest(&broker, NAMED, kind).await.is_none(),
            "{kind} under the named strategy"
        );
    }
    assert!(newest(&broker, "client-mcp", "positions").await.is_none());

    // The report: each account's kind, and no address, size or price.
    let text = std::fs::read_to_string(status.path().join("exec-hyperliquid.json")).unwrap();
    assert!(
        !text.contains(&MASTER[2..]) && !text.contains(&SUB[2..]),
        "{text}"
    );
    for figure in ["41000", "0.001", "0.111", "0.01\""] {
        assert!(!text.contains(figure), "{figure} in {text}");
    }
    let _ = stop.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shared_account_whose_position_cannot_be_read_takes_no_order() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let status = tempfile::tempdir().unwrap();
    /// A venue that answers everything but the account's positions.
    #[derive(Clone)]
    struct NoPositions(Standin);
    impl galata_exec::venue::Venue for NoPositions {
        async fn info(
            &self,
            body: serde_json::Value,
        ) -> Result<serde_json::Value, galata_exec::venue::VenueError> {
            let answer = self.0.info(body.clone()).await?;
            if body["type"] == "clearinghouseState" && body["user"] == MASTER {
                return Ok(serde_json::json!({}));
            }
            Ok(answer)
        }
        async fn exchange(
            &self,
            body: serde_json::Value,
        ) -> Result<serde_json::Value, galata_exec::venue::VenueError> {
            self.0.exchange(body).await
        }
    }
    let inner = Standin::default();
    let venue = NoPositions(inner.clone());
    let accounts = Resolved(BTreeMap::from([(
        "acct".to_string(),
        Address::parse(MASTER).unwrap(),
    )]));
    let assets = Assets::load(&venue, &[]).await.unwrap();
    let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
    let agent = signer.address();
    inner.with(|s| {
        s.master = Some(MASTER.into());
        s.agents = vec![(
            agent.text(),
            "galata-exec".into(),
            now_ms() + 86_400_000 * 100,
        )]
    });
    let mut exec = Exec::new("hyperliquid", venue.clone(), signer, accounts, assets, 0.9);
    exec.set_shared(rules(), Some("acct"));
    std::fs::write(
        status.path().join("ledger-hyperliquid.json"),
        serde_json::to_vec(&serde_json::json!({"accounts": {"acct": {
            "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}}))
        .unwrap(),
    )
    .unwrap();
    let client = as_identity(&broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let path = status.path().to_path_buf();
    tokio::spawn(async move {
        let _ = serve(
            exec,
            &venue,
            client,
            Serving {
                venue: "hyperliquid".into(),
                aliases: vec!["acct".into()],
                status: path,
                wallet: WalletCheck {
                    master: Address::parse(MASTER).unwrap(),
                    agent,
                    warn_days: 14,
                },
                books_from_ms: None,
                adopt_after_ms: 0,
                journal_placements: false,
            },
            async {
                let _ = stopped.await;
            },
        )
        .await;
    });
    let report = || -> serde_json::Value {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    };
    until("the report states why", || {
        report()["accounts"]["acct"]["window_unbuilt"].is_string()
    })
    .await;
    assert_eq!(report()["accounts"]["acct"]["window_rebuilt"], false);
    publish(&markets, &from_client("o-1", "0.001"), "acct:mcp:o-1").await;
    until_async("the refusal", || async {
        newest(&broker, "client-mcp", "refusals")
            .await
            .is_some_and(|r| r["by"] == "exec")
    })
    .await;
    let refusal = newest(&broker, "client-mcp", "refusals").await.unwrap();
    assert!(
        refusal["reason"]
            .as_str()
            .unwrap()
            .contains("has not recorded the account's positions"),
        "{refusal}"
    );
    assert!(orders_sent(&inner).is_empty(), "nothing was signed");
    let _ = stop.send(());
}

/// `mcp`'s stop-loss on the position the shared master holds in BTC, as
/// galata-markets publishes one: no size, reduce-only, under the schema a
/// trigger is written under.
fn stop_from_client(order: &str, at: &str) -> Message {
    let at = rust_decimal::Decimal::from_str(at).unwrap();
    let command = Command::Place(Place {
        cloid: mine(order),
        ticker: Ticker::new("BTC").unwrap(),
        dex: None,
        // The master is long: the stop sells.
        side: Side::Ask,
        size: rust_decimal::Decimal::ZERO,
        price: at,
        time_in_force: TimeInForce::Gtc,
        reduce_only: true,
        venue_reduce_only: true,
        trigger: Some(Trigger {
            kind: TriggerKind::StopLoss,
            price: at,
        }),
        attached: None,
    });
    Message {
        schema: command.schema(),
        command,
        ..from_client(order, "0")
    }
}

/// The venue's word on `mcp`'s stop `order`, as the ledger hands it on.
fn stop_update(order: &str, oid: &str, status: &str) -> galata_wire::Event {
    galata_wire::Event::OrderUpdate(
        serde_json::from_value(serde_json::json!({
            "market": "BTC", "side": "ask", "order_id": oid, "client_id": mine(order),
            "order_type": "Stop Market", "is_trigger": true, "position_tpsl": true,
            "size": "0", "remaining": "0", "limit_price": "35100",
            "trigger_price": "39000", "reduce_only": true, "status": status,
        }))
        .unwrap(),
    )
}

/// **A trigger's life on the strategy window** (`protective-orders`, "A
/// trigger's outcome is read by its id"): placed through the serving loop
/// as one reduce-only trigger for the whole position, then waiting,
/// triggered, filled, and for another one cancelled by the venue, each
/// stated with its kind and its trigger price under the client's name.
#[tokio::test(flavor = "multi_thread")]
async fn a_clients_stop_is_signed_and_its_life_is_stated_with_its_kind() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    // A position the owner opened by hand: what the stop protects.
    venue.with(|s| {
        s.positions
            .insert(MASTER.into(), vec![("BTC".into(), "0.01".into())])
    });
    let stop = start(&broker, &venue, status.path()).await;
    let report = || -> serde_json::Value {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    };
    until("the shared account's position recorded", || {
        report()["accounts"]["acct"]["window_rebuilt"] == true
            && report()["accounts"]["acct"]["started_clean"] == true
    })
    .await;

    // --- Placed: one request, the position grouping, no size of its own.
    let message = stop_from_client("a-stop", "39000");
    assert_eq!(message.schema, galata_wire::exec::SCHEMA_TRIGGER);
    publish(&markets, &message, "acct:mcp:a-stop").await;
    until("the stop's placement", || orders_sent(&venue).len() == 1).await;
    let sent = &orders_sent(&venue)[0];
    assert!(sent["vaultAddress"].is_null(), "signed for the master");
    assert_eq!(sent["action"]["grouping"], "positionTpsl");
    let order = &sent["action"]["orders"][0];
    assert_eq!(order["c"], mine("a-stop").as_str());
    assert_eq!(order["r"], true);
    assert_eq!(order["s"], "0");
    assert_eq!(order["t"]["trigger"]["tpsl"], "sl");
    assert_eq!(order["t"]["trigger"]["triggerPx"], "39000");
    let oid = venue
        .open_on(MASTER)
        .iter()
        .find(|o| o.cloid.as_deref() == Some(mine("a-stop").as_str()))
        .expect("resting on the master")
        .oid
        .to_string();
    until_async("galata-exec's word on the stop it placed", || async {
        newest(&broker, "client-mcp", "order_updates")
            .await
            .is_some_and(|u| u["cloid"] == mine("a-stop").as_str() && u["by"] == "exec")
    })
    .await;
    let placed = newest(&broker, "client-mcp", "order_updates")
        .await
        .unwrap();
    assert_journaled(&broker, "a-stop").await;
    assert_eq!(placed["trigger"], "stop_loss");
    assert_eq!(placed["reduce_only"], true);
    assert_eq!(placed["price"], "39000");

    // --- Waiting, triggered, filled: the venue's own word each time, as a
    // stop-loss at its trigger price, never at the price that bounds its fill.
    for word in ["open", "triggered", "filled"] {
        ledger(&broker, stop_update("a-stop", &oid, word)).await;
        until_async("the venue's word on the stop", || async {
            newest(&broker, "client-mcp", "order_updates")
                .await
                .is_some_and(|u| u["by"] == "venue" && u["status"] == word)
        })
        .await;
        let update = newest(&broker, "client-mcp", "order_updates")
            .await
            .unwrap();
        assert_eq!(update["cloid"], mine("a-stop").as_str(), "{word}");
        assert_eq!(update["trigger"], "stop_loss", "{word}");
        assert_eq!(update["price"], "39000", "{word}");
        assert_eq!(update["order_id"], oid.as_str(), "{word}");
    }

    // --- While one waits, the client's open set states it as a stop-loss.
    ledger(
        &broker,
        galata_wire::Event::StateSet(
            galata_wire::StateSet::of(
                galata_wire::Kind::Orders,
                vec![galata_wire::Event::Order(
                    serde_json::from_value(serde_json::json!({
                        "market": "BTC", "side": "ask", "order_id": "9100",
                        "client_id": mine("b-stop"), "order_type": "Stop Market",
                        "is_trigger": true, "position_tpsl": true, "remaining": "0",
                        "limit_price": "34200", "trigger_price": "38000",
                        "reduce_only": true,
                    }))
                    .unwrap(),
                )],
            )
            .unwrap(),
        ),
    )
    .await;
    until_async("the client's open set with its stop", || async {
        newest(&broker, "client-mcp", "open_orders")
            .await
            .is_some_and(|set| set["orders"][0]["cloid"] == mine("b-stop").as_str())
    })
    .await;
    let open = newest(&broker, "client-mcp", "open_orders").await.unwrap();
    assert_eq!(open["orders"][0]["trigger"], "stop_loss");
    assert_eq!(open["orders"][0]["price"], "38000");

    // --- Cancelled by the venue when the position closed elsewhere: its own
    // word is passed through.
    ledger(&broker, stop_update("b-stop", "9100", "reduceOnlyCanceled")).await;
    until_async("the venue's cancel of the stop", || async {
        newest(&broker, "client-mcp", "order_updates")
            .await
            .is_some_and(|u| u["status"] == "reduceOnlyCanceled")
    })
    .await;
    let cancelled = newest(&broker, "client-mcp", "order_updates")
        .await
        .unwrap();
    assert_eq!(cancelled["by"], "venue");
    assert_eq!(cancelled["cloid"], mine("b-stop").as_str());
    assert_eq!(cancelled["trigger"], "stop_loss");

    let _ = stop.send(());
}

// ---- add-exec-twap-orders ------------------------------------------------------------

/// `mcp`'s TWAP buy of `size` BTC over 60 minutes, valued at 41,000.
fn twap_from_client(order: &str, size: &str) -> Message {
    let command = Command::PlaceTwap(galata_wire::exec::PlaceTwap {
        cloid: mine(order),
        ticker: Ticker::new("BTC").unwrap(),
        dex: None,
        side: Side::Bid,
        size: rust_decimal::Decimal::from_str(size).unwrap(),
        minutes: 60,
        mid: rust_decimal::Decimal::from(41_000),
        venue_reduce_only: false,
    });
    Message {
        schema: command.schema(),
        command,
        ..from_client(order, size)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_clients_twap_is_recorded_told_attributed_and_taken_back_after_a_restart() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    let stop = start(&broker, &venue, status.path()).await;
    let report = || -> serde_json::Value {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    };
    until("the shared account's position recorded", || {
        report()["accounts"]["acct"]["window_rebuilt"] == true
    })
    .await;

    // --- Started: the venue's own action, and its TWAP id recorded.
    publish(&markets, &twap_from_client("tw-1", "0.04"), "acct:mcp:tw-1").await;
    let twaps_sent = || {
        venue.with(|s| {
            s.sent
                .iter()
                .filter(|b| b["action"]["type"] == "twapOrder")
                .count()
        })
    };
    until("the TWAP's placement", || twaps_sent() == 1).await;
    let twap_id = venue.with(|s| s.twaps.get(MASTER).unwrap()[0].0);
    let kv = async_nats::jetstream::new(markets.clone())
        .get_key_value(streams::EXEC_TWAPS_BUCKET)
        .await
        .unwrap();
    let key = format!("hyperliquid.acct.{twap_id}");
    until_async("the TWAP's record", || async {
        kv.get(&key).await.ok().flatten().is_some()
    })
    .await;
    let record: serde_json::Value =
        serde_json::from_slice(&kv.get(&key).await.unwrap().unwrap()).unwrap();
    assert_journaled(&broker, "tw-1").await;
    assert_eq!(record["cloid"], mine("tw-1").as_str());
    assert_eq!(record["client"], "mcp");
    assert_eq!(record["strategy"], NAMED);
    assert!(
        record.get("size").is_none(),
        "no size in the record: {record}"
    );

    // --- Told to its client: running, and listed with what remains.
    until_async("the TWAP running in the client's window", || async {
        newest(&broker, "client-mcp", "order_updates")
            .await
            .is_some_and(|u| u["twap"] == true && u["status"] == "running")
    })
    .await;
    let open = newest(&broker, "client-mcp", "open_orders").await.unwrap();
    assert_eq!(open["orders"][0]["twap"], true, "{open}");
    assert_eq!(open["orders"][0]["remaining"], "0.04", "{open}");

    // --- A slice's fill bears no client id: it is the client's by its TWAP id.
    let mut slice = fill_event("90001", "t-1", "bid", "0.01");
    if let galata_wire::Event::Fill(f) = &mut slice {
        f.twap_id = Some(twap_id);
    }
    ledger(&broker, slice).await;
    until_async("the slice's fill under the client", || async {
        newest(&broker, "client-mcp", "fills")
            .await
            .is_some_and(|f| f["cloid"] == mine("tw-1").as_str())
    })
    .await;

    // --- A restart cancels no TWAP and takes it back, with what filled.
    let _ = stop.send(());
    tokio::time::sleep(Duration::from_millis(300)).await;
    venue.with(|s| {
        s.twap_slice_fills = vec![serde_json::json!({
            "fill": {"coin": "BTC", "sz": "0.01", "px": "41000", "side": "B", "tid": "t-1"},
            "twapId": twap_id})]
    });
    let stop = start(&broker, &venue, status.path()).await;
    until("the restart's start cancel", || {
        report()["accounts"]["acct"]["started_clean"] == true
    })
    .await;
    assert!(
        venue.with(|s| s.sent.iter().all(|b| b["action"]["type"] != "twapCancel")),
        "no TWAP cancelled at a start"
    );
    assert_eq!(venue.with(|s| s.twaps.get(MASTER).unwrap().len()), 1);
    // The next open set states it again, as taken back.
    ledger(
        &broker,
        galata_wire::Event::StateSet(
            galata_wire::StateSet::of(galata_wire::Kind::Orders, vec![]).unwrap(),
        ),
    )
    .await;
    until_async("the TWAP listed again after the restart", || async {
        newest(&broker, "client-mcp", "open_orders")
            .await
            .is_some_and(|o| {
                o["orders"][0]["twap"] == true && o["orders"][0]["remaining"] == "0.03"
            })
    })
    .await;
    let _ = stop.send(());
}

#[tokio::test(flavor = "multi_thread")]
async fn advertised_shared_client_limits_preserve_policy_and_account() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let status = tempfile::tempdir().unwrap();
    let venue = Standin::default();
    let stop = start(&broker, &venue, status.path()).await;
    until("shared ready", || {
        std::fs::read(status.path().join("exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok())
            .is_some_and(|r| r["accounts"]["acct"]["window_rebuilt"] == true)
    })
    .await;
    for (i, (policy, word)) in [
        (TimeInForce::Gtc, "Gtc"),
        (TimeInForce::Ioc, "Ioc"),
        (TimeInForce::Alo, "Alo"),
    ]
    .into_iter()
    .enumerate()
    {
        let mut m = from_client(word, "0.001");
        let Command::Place(p) = &mut m.command else {
            unreachable!()
        };
        p.time_in_force = policy;
        publish(&markets, &m, word).await;
        until("client limit", || orders_sent(&venue).len() == i + 1).await;
        let orders = orders_sent(&venue);
        assert!(orders[i]["vaultAddress"].is_null());
        assert_eq!(orders[i]["action"]["orders"][0]["t"]["limit"]["tif"], word);
    }
    let _ = stop.send(());
}
