//! **A client's order on a shared master, end to end** (`add-exec-shared-accounts`,
//! task 5.1): galata-markets and galata-exec both running, over a real
//! `nats-server` with the generated table, against the stand-in venue.
//!
//! ```text
//!   mcp --POST /v1/exec/hyperliquid/acct/orders--> galata-markets
//!        --exec.orders.hyperliquid.acct--> galata-exec --signed, no vault--> stand-in venue
//!   ledger (stood in for) --accounts.hyperliquid.acct.*--> galata-exec, galata-markets
//!   galata-exec --strategies.hyperliquid.acct.client-mcp.*--> galata-markets
//!   mcp --GET .../orders/{id}--> filled;  watcher --GET /v1/strategies/...--> under its strategy
//! ```
//!
//! An algo's order on the algo account beside it is placed as before, and an
//! order the owner placed by hand on the master is never touched.
//!
//! Every name is a placeholder (`acct` the shared master, `acct_s2` an algo
//! account); prices, sizes and limits are synthetic.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_EXEC, GALATA_EXEC_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX, Subject, streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_exec::accounts::Resolved;
use galata_exec::bus::{Serving, WalletCheck, serve};
use galata_exec::exec::{Assets, Exec};
use galata_exec::sign::{Address, ApiKey, Network};
use galata_exec::standin::Standin;
use galata_exec::venue::Signer;
use galata_markets::access::{Tokens, token_var};
use galata_markets::algos::digest;
use galata_markets::watchlist::Listings;
use galata_markets::{Markets, service};
use galata_wire::client_id::ClientId;
use galata_wire::shared::{ClientTable, Shared, Written};
use galata_wire::watchlist::{Contract, Listed, Listing};
use galata_wire::{Account, Envelope, Event, Num, Quote, Ticker, Venue};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use support::{Broker, connect_with};
use tower::ServiceExt;

struct Stand;

impl SecretSource for Stand {
    fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
        Ok(Secret::new(format!("stand-in-{name}")))
    }
}

const MASTER: &str = "0x1111111111111111111111111111111111111111";
const SUB: &str = "0x2222222222222222222222222222222222222222";
const A1: &str = "algo-token-a1-0123456789abcdef0123456789abcdef";
const ORDERS: &str = "/v1/exec/hyperliquid/acct/orders";
/// An order placed from the desk, under an id of its own.
const DESK: &str = "0x9f3c00000000000000000000000000ab";

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// The venue client id of `mcp`'s order `id`.
fn mine(id: &str) -> String {
    ClientId::derive(1, id).unwrap().to_cloid()
}

/// One document's shared accounts and limits, as both services resolve them.
fn rules() -> Shared {
    let table = ClientTable {
        accounts: vec!["acct".into()],
        order_usd: Some("1000".into()),
        instrument_usd: Some("5000".into()),
        twap_usd: None,
        price_band_pct: Written::Whole(5),
        orders_per_minute: 10,
    };
    Shared::resolve(
        "hyperliquid",
        &["acct_s2".to_string()],
        &["acct".to_string()],
        &BTreeMap::from([("mcp".to_string(), table)]),
    )
    .unwrap()
}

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

/// As capture: BTC quoted now with its mid at 100, and the venue's listing.
async fn market(broker: &Broker) {
    let client = connect_with(
        broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("hyperliquid")),
    )
    .await;
    let at = galata_markets::now_micros();
    let n = |s: &str| Num::from_str(s).unwrap();
    let quote = Envelope::new(
        Venue::new("hyperliquid").unwrap(),
        Ticker::new("BTC").unwrap(),
        Some(at),
        at,
        Event::Quote(Quote {
            bid_px: Some(n("99.5")),
            ask_px: Some(n("100.5")),
            bid_sz: Some(n("50")),
            ask_sz: Some(n("50")),
            bid_spread: None,
            ask_spread: None,
        }),
    );
    client
        .publish(
            Subject::of(&quote).unwrap().as_str().to_string(),
            galata_broker::encode(&quote).unwrap().into(),
        )
        .await
        .unwrap();
    client.flush().await.unwrap();
    let listing = Listing {
        venue: "hyperliquid".into(),
        part: "main".into(),
        dex: None,
        read_at_micros: at,
        refresh_secs: 300,
        quote: Some("USDC".into()),
        instruments: vec![Listed {
            name: "BTC".into(),
            ticker: "BTC".into(),
            contract: Contract::Perpetual,
            active: true,
        }],
    };
    async_nats::jetstream::new(client)
        .publish(
            "listings.hyperliquid.main",
            serde_json::to_vec(&listing).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
}

/// As the ledger: one of the shared master's messages, acknowledged.
async fn ledger(broker: &Broker, event: Event) {
    let js = async_nats::jetstream::new(support::connect(broker, support::TEST_LEDGER).await);
    let at = galata_markets::now_micros();
    let envelope = Envelope::for_account(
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

/// The master's complete set of positions: `size` BTC, or none.
fn held(size: Option<&str>) -> Event {
    let rows = size
        .map(|size| {
            Event::Position(serde_json::from_value(json!({"ticker": "BTC", "size": size})).unwrap())
        })
        .into_iter()
        .collect();
    Event::StateSet(galata_wire::StateSet::of(galata_wire::Kind::Positions, rows).unwrap())
}

struct Rig {
    broker: Broker,
    app: Router,
    venue: Standin,
    dir: tempfile::TempDir,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

/// galata-markets and galata-exec, one status folder between them, as on the
/// machine: galata-exec writes its report there and galata-markets reads it.
async fn rig(venue: Standin) -> Rig {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    market(&broker).await;

    let dir = tempfile::tempdir().unwrap();
    let status = dir.path().join("status");
    std::fs::create_dir_all(&status).unwrap();
    // The ledger's report: both accounts' streams connected. The master's
    // fills read `lost`, as a master traded by hand for years does: the venue
    // no longer serves fills as old as its positions. The algo account's do not.
    let trusted = json!({"stream_connected": true, "events": {"fills": {"reach": "unknown"}}});
    let master = json!({"stream_connected": true, "events": {"fills": {"reach": "lost"}}});
    std::fs::write(
        status.join("ledger-hyperliquid.json"),
        serde_json::to_vec(&json!({"accounts": {"acct": master, "acct_s2": trusted}})).unwrap(),
    )
    .unwrap();

    // ---- galata-markets
    let bus = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let mut markets = Markets::over(dir.path().join("tape"));
    markets
        .exec_accounts
        .entry("hyperliquid".into())
        .or_default()
        .insert("acct_s2".into());
    markets.exec_shared.insert("hyperliquid".into(), rules());
    markets.health.status = status.clone();
    let state = dir.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    markets.state = Some(galata_markets::state::StateLog::open(&state).unwrap());
    markets.listings = Listings::default();
    tokio::spawn(galata_markets::watchlist::follow_listings(
        bus.clone(),
        markets.listings.clone(),
    ));
    for _ in 0..100 {
        if markets.listings.of("hyperliquid").contains_key("main") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    tokio::spawn(galata_markets::algos::follow(
        bus.clone(),
        markets.algos.clone(),
    ));
    markets.bus = Some(bus);
    markets.algo_activity =
        galata_markets::algo_activity::Activity::in_memory(galata_markets::now_micros());
    let app = service(Tokens::from_source(&Stand).unwrap(), Arc::new(markets));

    let mut rig = Rig {
        broker,
        app,
        venue: venue.clone(),
        dir,
        stop: None,
    };
    // The algo's record, before galata-exec starts: it reads the numbers.
    rig.algo().await;

    // ---- galata-exec
    let accounts = Resolved(BTreeMap::from([
        ("acct_s2".to_string(), Address::parse(SUB).unwrap()),
        ("acct".to_string(), Address::parse(MASTER).unwrap()),
    ]));
    let assets = Assets::load(&venue, &[]).await.unwrap();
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
    let client = as_identity(&rig.broker, GALATA_EXEC, GALATA_EXEC_INBOX).await;
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        let result = serve(
            exec,
            &venue,
            client,
            Serving {
                venue: "hyperliquid".into(),
                aliases: vec!["acct_s2".into(), "acct".into()],
                status,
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
        if let Err(e) = result {
            panic!("galata-exec stopped: {e}");
        }
    });
    rig.stop = Some(stop);
    rig
}

impl Rig {
    async fn ask(
        &self,
        method: &str,
        path: &str,
        bearer: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", format!("Bearer {bearer}"));
        let body = match body {
            Some(b) => {
                request = request.header("Content-Type", "application/json");
                Body::from(serde_json::to_vec(&b).unwrap())
            }
            None => Body::empty(),
        };
        let response = self
            .app
            .clone()
            .oneshot(request.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        let value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        (status, value)
    }

    /// A request as one of the table's clients.
    async fn as_client(
        &self,
        client: &str,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let bearer = format!("stand-in-{}", token_var(client));
        self.ask(method, path, &bearer, body).await
    }

    /// Ask until `ok` says the answer is the one waited for.
    async fn until(
        &self,
        what: &str,
        client: &str,
        path: &str,
        ok: impl Fn(StatusCode, &Value) -> bool,
    ) -> Value {
        let mut last = Value::Null;
        for _ in 0..200 {
            let (status, body) = self.as_client(client, "GET", path, None).await;
            if ok(status, &body) {
                return body;
            }
            last = body;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("never: {what}: {last}");
    }

    /// The algo `a1`, recorded on the algo account and enabled.
    async fn algo(&self) {
        let (status, body) = self
            .as_client(
                "operator",
                "PUT",
                "/v1/algos/a1",
                Some(json!({
                    "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s2",
                    "token_sha256": digest(A1.as_bytes()),
                    "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
                    "limits": {"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"},
                })),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let (status, body) = self
            .as_client("controlboard", "POST", "/v1/algos/a1/enable", None)
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }

    fn report(&self) -> Value {
        std::fs::read(self.dir.path().join("status/exec-hyperliquid.json"))
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    }

    /// The orders galata-exec signed and sent, in order.
    fn orders_sent(&self) -> Vec<Value> {
        self.venue.with(|s| {
            s.sent
                .iter()
                .filter(|b| b["action"]["type"] == "order")
                .cloned()
                .collect()
        })
    }

    /// The venue's id of the order resting on the master under `cloid`.
    fn resting(&self, cloid: &str) -> Option<String> {
        self.venue
            .open_on(MASTER)
            .iter()
            .find(|o| o.cloid.as_deref() == Some(cloid))
            .map(|o| o.oid.to_string())
    }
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

#[tokio::test(flavor = "multi_thread")]
async fn a_clients_order_is_signed_for_the_shared_master_filled_attributed_and_read_back() {
    let venue = Standin::default();
    // The owner's own trading on the master, before anything starts: a limit
    // order under the desk's own id, and a stop.
    let desk_limit = venue.rest(MASTER, Some(DESK));
    let desk_stop = venue.rest_stop(MASTER);
    let rig = rig(venue).await;
    until("galata-exec has recorded the master's position", || {
        let report = rig.report();
        report["accounts"]["acct"]["window_rebuilt"] == true
            && report["accounts"]["acct"]["started_clean"] == true
            && report["accounts"]["acct_s2"]["window_rebuilt"] == true
    })
    .await;
    assert_eq!(rig.report()["accounts"]["acct"]["kind"], "shared");
    assert_eq!(rig.report()["accounts"]["acct_s2"]["kind"], "algo");
    // The ledger states the master flat.
    ledger(&rig.broker, held(None)).await;

    // ---- The client places, naming its strategy.
    let (status, body) = rig
        .as_client(
            "mcp",
            "POST",
            ORDERS,
            Some(json!({
                "client_order_id": "o-1", "ticker": "BTC", "side": "buy",
                "size": "1", "price": "100", "strategy": "basis-carry",
            })),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["cloid"], mine("o-1").as_str());

    // galata-exec signed it for the master: no vault named.
    until("the client's order at the venue", || {
        rig.resting(&mine("o-1")).is_some()
    })
    .await;
    let sent = rig.orders_sent();
    assert_eq!(sent.len(), 1);
    assert!(sent[0]["vaultAddress"].is_null(), "{}", sent[0]);
    assert_eq!(sent[0]["action"]["orders"][0]["c"], mine("o-1").as_str());
    let oid = rig.resting(&mine("o-1")).unwrap();

    // It reads back by its id: resting, with the venue's id of it.
    let read = rig
        .until(
            "the order read as open",
            "mcp",
            &format!("{ORDERS}/o-1"),
            |s, b| s == StatusCode::OK && b["status"] == "open",
        )
        .await;
    assert_eq!(read["order_id"], oid.as_str());
    assert_eq!(read["filled"], "0");
    assert_eq!(read["side"], "bid");

    // ---- An algo's order on the algo account beside it, as before.
    let algo_order = json!({
        "client_order_id": "a1-r1-1", "ticker": "BTC", "side": "buy",
        "size": "1", "price": "100",
    });
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/acct_s2/orders",
            A1,
            Some(algo_order.clone()),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    until("the algo's order at the venue", || {
        rig.orders_sent().len() == 2
    })
    .await;
    let sent = rig.orders_sent();
    assert_eq!(
        sent[1]["vaultAddress"], SUB,
        "under the sub-account's vault"
    );
    assert_eq!(rig.venue.open_on(SUB).len(), 1);
    // The algo is refused on the master, and the client on the algo account.
    let (status, _) = rig.ask("POST", ORDERS, A1, Some(algo_order)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = rig
        .as_client(
            "mcp",
            "POST",
            "/v1/exec/hyperliquid/acct_s2/orders",
            Some(
                json!({"client_order_id": "o-9", "ticker": "BTC", "side": "buy",
                        "size": "1", "price": "100"}),
            ),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // ---- The venue fills the client's order, as the ledger states it.
    ledger(
        &rig.broker,
        Event::OrderUpdate(
            serde_json::from_value(json!({
                "market": "BTC", "side": "bid", "order_id": oid, "client_id": mine("o-1"),
                "order_type": "Limit", "status": "filled",
            }))
            .unwrap(),
        ),
    )
    .await;
    ledger(
        &rig.broker,
        Event::Fill(
            serde_json::from_value(json!({
                "market": "BTC", "side": "bid", "price": "100", "size": "1",
                "direction": "Open Long", "fee": "0", "fee_token": "USDC",
                "order_id": oid, "trade_id": "9001",
            }))
            .unwrap(),
        ),
    )
    .await;
    ledger(&rig.broker, held(Some("1"))).await;

    // Read back by its id: filled, how much and at what price.
    let read = rig
        .until(
            "the order read as filled",
            "mcp",
            &format!("{ORDERS}/o-1"),
            |s, b| s == StatusCode::OK && b["status"] == "filled" && b["filled"] == "1",
        )
        .await;
    assert_eq!(read["average_price"], "100");
    assert_eq!(read["client_order_id"], "o-1");
    assert_eq!(read["refused_by"], Value::Null);
    assert!(
        !read.to_string().contains(&MASTER[2..]),
        "no address: {read}"
    );

    // Attributed in the drill-down to the strategy the order named, by the
    // client id galata-markets stored: never to the client's reserved name.
    let listing = rig
        .until(
            "the drill-down attributes the fill",
            "watcher",
            "/v1/strategies/hyperliquid/acct",
            |s, b| {
                s == StatusCode::OK
                    && b["strategies"]
                        .as_array()
                        .is_some_and(|all| all.iter().any(|s| s["strategy"] == "basis-carry"))
            },
        )
        .await;
    let names: Vec<&str> = listing["strategies"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["strategy"].as_str())
        .collect();
    assert!(!names.contains(&"client-mcp"), "{names:?}");
    let (status, fills) = rig
        .as_client(
            "watcher",
            "GET",
            "/v1/strategies/hyperliquid/acct/basis-carry/fills?ticker=BTC",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{fills}");
    let ids: Vec<&str> = fills["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["order_id"].as_str())
        .collect();
    assert_eq!(ids, [oid.as_str()], "{fills}");

    // The master holds what the fill made it: no mismatch.
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    assert_eq!(rig.report()["accounts"]["acct"]["mismatched"], json!([]));

    // ---- A second order rests; the client cancels every order of its own.
    let (status, body) = rig
        .as_client(
            "mcp",
            "POST",
            ORDERS,
            Some(
                json!({"client_order_id": "o-2", "ticker": "BTC", "side": "buy",
                        "size": "1", "price": "99"}),
            ),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    until("the second order at the venue", || {
        rig.resting(&mine("o-2")).is_some()
    })
    .await;
    let second = rig.resting(&mine("o-2")).unwrap();
    let (status, body) = rig.as_client("mcp", "DELETE", ORDERS, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    until("the client's orders cancelled", || {
        rig.resting(&mine("o-2")).is_none()
    })
    .await;
    // The owner's limit order and stop still rest, and so does the algo's.
    let left: Vec<u64> = rig.venue.open_on(MASTER).iter().map(|o| o.oid).collect();
    assert_eq!(left, vec![desk_limit, desk_stop]);
    assert_eq!(rig.venue.open_on(SUB).len(), 1);
    // A cancel of every order names none, so galata-exec states none: the
    // venue's own word on each arrives through the ledger.
    ledger(
        &rig.broker,
        Event::OrderUpdate(
            serde_json::from_value(json!({
                "market": "BTC", "side": "bid", "order_id": second, "client_id": mine("o-2"),
                "order_type": "Limit", "status": "canceled",
            }))
            .unwrap(),
        ),
    )
    .await;
    let read = rig
        .until(
            "the order read as cancelled",
            "mcp",
            &format!("{ORDERS}/o-2"),
            |s, b| s == StatusCode::OK && b["status"] == "cancelled",
        )
        .await;
    assert_eq!(read["filled"], "0");

    // galata-exec's report holds no address, size or price.
    let text =
        std::fs::read_to_string(rig.dir.path().join("status/exec-hyperliquid.json")).unwrap();
    assert!(
        !text.contains(&MASTER[2..]) && !text.contains(&SUB[2..]),
        "{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn scoped_intent_reuses_client_grants_and_reads_the_same_native_order() {
    let rig = rig(Standin::default()).await;
    until("account ready", || {
        rig.report()["accounts"]["acct"]["window_rebuilt"] == true
    })
    .await;
    ledger(&rig.broker, held(None)).await;
    let path = "/v1/exec/hyperliquid/acct/intents";
    let request = json!({"protocol":"1","body":{
        "venue":"hyperliquid","alias":"acct","ticker":"BTC","owner":{"client":"mcp"},
        "intent_id":"intent-1","logical_id":"intent-1","permission":"native_only",
        "value":{"submit":{"side":"bid","size":"1","instruction":{"limit":"100"},"policy":"post_only","reduce_only":false}}
    }});
    for (field, value) in [
        ("owner", json!({"client":"desk"})),
        ("alias", json!("other")),
    ] {
        let mut bad = request.clone();
        bad["body"][field] = value;
        assert_eq!(
            rig.as_client("mcp", "POST", path, Some(bad)).await.0,
            StatusCode::FORBIDDEN
        );
    }
    for (field, value) in [
        ("policy", json!("fok")),
        ("instruction", json!("vwap")),
        ("instruction", json!("iceberg")),
        ("trigger", json!(["stop_loss", "90"])),
    ] {
        let mut bad = request.clone();
        bad["body"]["value"]["submit"][field] = value;
        assert_eq!(
            rig.as_client("mcp", "POST", path, Some(bad)).await.0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
    assert!(rig.orders_sent().is_empty());
    let (status, ack) = rig
        .as_client("mcp", "POST", path, Some(request.clone()))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{ack}");
    assert_eq!(ack["protocol"], "1");
    assert_eq!(ack["body"]["cloid"], mine("intent-1"));
    let report = rig
        .until(
            "intent open",
            "mcp",
            &format!("{ORDERS}/intent-1"),
            |_, v| v["status"] == "open",
        )
        .await;
    assert_eq!(report["execution"]["mode"], "native");
    assert_eq!(report["execution"]["owner"], "mcp");
    let (_, repeat) = rig.as_client("mcp", "POST", path, Some(request)).await;
    assert_eq!(repeat["body"]["repeat"], true);
    let orders = rig.orders_sent();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0]["action"]["orders"][0]["t"]["limit"]["tif"], "Alo");
}
