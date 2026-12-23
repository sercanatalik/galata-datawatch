//! `shared-account-orders` at galata-markets, against a real `nats-server`
//! (the broker's own harness, shared by path): a client granted real orders
//! places, amends, cancels and reads its own orders on a shared account
//! (`add-exec-shared-accounts`, tasks 4.2 to 4.6).
//!
//! ```text
//!   mcp --POST /v1/exec/hyperliquid/acct/orders--> galata-markets
//!          checks (the ACCOUNT's position, the client's limits),
//!          the price band (the market window's mid), the rate
//!       --> STRATEGIES  hyperliquid.acct.cid.<venue client id>   (first)
//!       --> EXEC_ORDERS exec.orders.hyperliquid.acct             (then)
//!   galata-exec (stood in for here) --strategies.hyperliquid.acct.client-mcp.*--> the reads
//! ```
//!
//! Every name is a placeholder: `acct` is the shared master, `acct_s2` an algo
//! account, `acct_s3` a shared account `mcp` is not named for. Prices, sizes
//! and limits are synthetic.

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
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, Subject, streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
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

fn n(s: &str) -> Num {
    Num::from_str(s).unwrap()
}

const A1: &str = "algo-token-a1-0123456789abcdef0123456789abcdef";
const PATH: &str = "/v1/exec/hyperliquid/acct/orders";
/// An order placed from the desk, under an id of its own.
const DESK: &str = "0x9f3c00000000000000000000000000ab";

/// The venue client id of `mcp`'s order `id`.
fn mine(id: &str) -> String {
    ClientId::derive(1, id).unwrap().to_cloid()
}

/// A quote of `ticker` with its mid at 100, received `age` ago.
fn quote(ticker: &str, age: Duration) -> Envelope {
    let at = galata_markets::now_micros() - age.as_micros() as i64;
    Envelope::new(
        Venue::new("hyperliquid").unwrap(),
        Ticker::new(ticker).unwrap(),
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
    )
}

async fn capture(broker: &Broker, envelopes: Vec<Envelope>) {
    let client = connect_with(
        broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("hyperliquid")),
    )
    .await;
    for e in envelopes {
        let subject = Subject::of(&e).unwrap();
        client
            .publish(
                subject.as_str().to_string(),
                galata_broker::encode(&e).unwrap().into(),
            )
            .await
            .unwrap();
    }
    client.flush().await.unwrap();
}

async fn list(broker: &Broker) {
    let client = connect_with(
        broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("hyperliquid")),
    )
    .await;
    let perp = |ticker: &str| Listed {
        name: ticker.into(),
        ticker: ticker.into(),
        contract: Contract::Perpetual,
        active: true,
    };
    let listing = Listing {
        venue: "hyperliquid".into(),
        part: "main".into(),
        dex: None,
        read_at_micros: galata_markets::now_micros(),
        refresh_secs: 300,
        quote: None,
        instruments: vec![perp("BTC"), perp("ETH"), perp("SOL")],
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

/// `mcp`'s table, as `[exec.hyperliquid.clients.mcp]` states it.
fn table(instrument_usd: Option<&str>, per_minute: u32) -> ClientTable {
    ClientTable {
        accounts: vec!["acct".into()],
        order_usd: Some("1000".into()),
        instrument_usd: instrument_usd.map(str::to_string),
        twap_usd: None,
        price_band_pct: Written::Whole(5),
        orders_per_minute: per_minute,
    }
}

/// The algo account `acct_s2`, the shared master `acct` named for `mcp`, and
/// the shared `acct_s3` named for nobody.
fn shared(table: ClientTable) -> Shared {
    Shared::resolve(
        "hyperliquid",
        &["acct_s2".to_string()],
        &["acct".to_string(), "acct_s3".to_string()],
        &BTreeMap::from([("mcp".to_string(), table)]),
    )
    .unwrap()
}

#[derive(Clone, Copy)]
enum Who<'a> {
    Client(&'a str),
    Token(&'a str),
}

const MCP: Who<'static> = Who::Client("mcp");
const TELEGRAM: Who<'static> = Who::Client("telegram");
/// The login the Telegram app acts for: a placeholder.
const OWNER: &str = "owner@example.com";

struct Rig {
    broker: Broker,
    /// Connected as galata-markets.
    writer: async_nats::Client,
    app: Router,
    /// galata-markets' own state.
    markets: Arc<Markets>,
    dir: tempfile::TempDir,
}

async fn rig_with(rules: Shared) -> Rig {
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    // BTC quoted now; ETH's newest quote two minutes old; SOL never quoted.
    capture(
        &broker,
        vec![
            quote("BTC", Duration::ZERO),
            quote("ETH", Duration::from_secs(120)),
        ],
    )
    .await;
    list(&broker).await;

    let dir = tempfile::tempdir().unwrap();
    let bus = connect_with(
        &broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;
    let mut markets = Markets::over(dir.path().join("tape"));
    markets
        .exec_accounts
        .entry("hyperliquid".into())
        .or_default()
        .insert("acct_s2".into());
    markets.exec_shared.insert("hyperliquid".into(), rules);
    let status = dir.path().join("status");
    std::fs::create_dir_all(&status).unwrap();
    markets.health.status = status;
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
    let writer = bus.clone();
    markets.bus = Some(bus);
    markets.algo_activity =
        galata_markets::algo_activity::Activity::in_memory(galata_markets::now_micros());
    let markets = Arc::new(markets);
    let tokens = Tokens::from_source(&Stand)
        .unwrap()
        .with_logins([OWNER.to_string()].into());
    let app = service(tokens, markets.clone());
    let rig = Rig {
        broker,
        writer,
        app,
        markets,
        dir,
    };
    rig.reports(Report::default());
    rig.positions(&[]).await;
    rig
}

async fn rig() -> Rig {
    rig_with(shared(table(Some("5000"), 60))).await
}

/// What galata-exec's report states of the shared master.
struct Report {
    mismatched: Vec<&'static str>,
    heartbeat_ms: u64,
    halted: bool,
    rebuilt: bool,
}

impl Default for Report {
    fn default() -> Report {
        Report {
            mismatched: Vec::new(),
            heartbeat_ms: now_ms(),
            halted: false,
            rebuilt: true,
        }
    }
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

impl Rig {
    async fn ask(
        &self,
        method: &str,
        path: &str,
        who: Who<'_>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let bearer = match who {
            Who::Client(client) => format!("stand-in-{}", token_var(client)),
            Who::Token(token) => token.to_string(),
        };
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", format!("Bearer {bearer}"));
        // The Telegram app acts for the login it states.
        if matches!(who, Who::Client("telegram")) {
            request = request.header(galata_markets::access::ACTING_FOR, OWNER);
        }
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

    /// `mcp` places `body` on the shared master.
    async fn place(&self, body: Value) -> (StatusCode, Value) {
        self.ask("POST", PATH, MCP, Some(body)).await
    }

    /// galata-exec's report and the ledger's, as their services write them.
    fn reports(&self, report: Report) {
        let status = self.dir.path().join("status");
        let account = json!({
            "kind": "shared", "window_rebuilt": report.rebuilt,
            "mismatched": report.mismatched, "halted": report.halted,
        });
        std::fs::write(
            status.join("exec-hyperliquid.json"),
            serde_json::to_vec(&json!({
                "heartbeat_ms": report.heartbeat_ms,
                "accounts": {"acct": account,
                    "acct_s2": {"kind": "algo", "window_rebuilt": true, "mismatched": []}},
            }))
            .unwrap(),
        )
        .unwrap();
        let trusted = json!({"stream_connected": true, "events": {"fills": {"reach": "unknown"}}});
        std::fs::write(
            status.join("ledger-hyperliquid.json"),
            serde_json::to_vec(&json!({"accounts": {"acct": trusted, "acct_s2": trusted}}))
                .unwrap(),
        )
        .unwrap();
    }

    /// As the ledger: the shared master's complete set of positions.
    async fn positions(&self, held: &[(&str, &str)]) {
        let rows = held
            .iter()
            .map(|(ticker, size)| {
                Event::Position(
                    serde_json::from_value(json!({"ticker": ticker, "size": size})).unwrap(),
                )
            })
            .collect();
        let at = galata_markets::now_micros();
        let envelope = Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            Account::new("acct").unwrap(),
            Some(at),
            at,
            Event::StateSet(galata_wire::StateSet::of(galata_wire::Kind::Positions, rows).unwrap()),
        );
        let js =
            async_nats::jetstream::new(support::connect(&self.broker, support::TEST_LEDGER).await);
        js.publish(
            "accounts.hyperliquid.acct.positions",
            galata_broker::encode(&envelope).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
    }

    /// As galata-exec: one message of `mcp`'s window on the shared master.
    async fn window(&self, kind: &str, value: Value) {
        let exec = connect_with(
            &self.broker,
            galata_broker::GALATA_EXEC,
            async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_EXEC_INBOX),
        )
        .await;
        async_nats::jetstream::new(exec)
            .publish(
                streams::strategy_subject("hyperliquid", "acct", "client-mcp", kind),
                serde_json::to_vec(&value).unwrap().into(),
            )
            .await
            .unwrap()
            .await
            .unwrap();
    }

    /// As galata-exec: every command stored on the order stream.
    async fn commands(&self) -> Vec<Value> {
        use futures_util::StreamExt;
        let exec = connect_with(
            &self.broker,
            galata_broker::GALATA_EXEC,
            async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_EXEC_INBOX),
        )
        .await;
        let stream = async_nats::jetstream::new(exec)
            .get_stream(streams::EXEC_ORDER_STREAM)
            .await
            .unwrap();
        let consumer = stream
            .create_consumer(async_nats::jetstream::consumer::pull::OrderedConfig::default())
            .await
            .unwrap();
        let pending = consumer.cached_info().num_pending;
        let mut out = Vec::new();
        if pending == 0 {
            return out;
        }
        let mut messages = consumer.messages().await.unwrap();
        while out.len() < pending as usize {
            let m = tokio::time::timeout(Duration::from_secs(3), messages.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut value: Value = serde_json::from_slice(&m.payload).unwrap();
            value["subject"] = json!(m.subject.as_str());
            out.push(value);
        }
        out
    }

    /// As galata-exec: when the broker stored each command, in order.
    async fn command_times(&self) -> Vec<time::OffsetDateTime> {
        use futures_util::StreamExt;
        let exec = connect_with(
            &self.broker,
            galata_broker::GALATA_EXEC,
            async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_EXEC_INBOX),
        )
        .await;
        let consumer = async_nats::jetstream::new(exec)
            .get_stream(streams::EXEC_ORDER_STREAM)
            .await
            .unwrap()
            .create_consumer(async_nats::jetstream::consumer::pull::OrderedConfig::default())
            .await
            .unwrap();
        let pending = consumer.cached_info().num_pending as usize;
        let mut out = Vec::new();
        if pending == 0 {
            return out;
        }
        let mut messages = consumer.messages().await.unwrap();
        while out.len() < pending {
            let m = tokio::time::timeout(Duration::from_secs(3), messages.next())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            out.push(m.info().unwrap().published);
        }
        out
    }

    /// As galata-exec: `mcp`'s order `id` rests at the venue, a buy of 1 BTC
    /// at 100.
    async fn resting(&self, id: &str) {
        self.window(
            "order_updates",
            json!({"cloid": mine(id), "order_id": "501", "by": "exec", "status": "resting",
                   "coin": "BTC", "side": "bid", "size": "1", "price": "100", "at_ms": 10}),
        )
        .await;
    }

    /// The strategy stored for a venue client id on the shared master.
    async fn stored_strategy(&self, cloid: &str) -> Option<Value> {
        let store = async_nats::jetstream::new(self.writer.clone())
            .get_key_value(streams::STRATEGIES_BUCKET)
            .await
            .unwrap();
        let bytes = store
            .get(format!("hyperliquid.acct.cid.{cloid}"))
            .await
            .unwrap()?;
        serde_json::from_slice(&bytes).ok()
    }

    /// The algo `a1`, recorded on the algo account and enabled.
    async fn algo(&self) {
        let (status, body) = self
            .ask(
                "PUT",
                "/v1/algos/a1",
                Who::Client("operator"),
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
            .ask(
                "POST",
                "/v1/algos/a1/enable",
                Who::Client("controlboard"),
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
}

/// A limit order on BTC: `size` at `price`, worth `size * price` USD.
fn order(id: &str, side: &str, size: &str, price: &str, extra: Value) -> Value {
    let mut body = json!({
        "client_order_id": id, "ticker": "BTC", "side": side,
        "size": size, "price": price,
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

/// A buy of 1 at 100: 100 USD, at the mid.
fn buy(id: &str) -> Value {
    order(id, "buy", "1", "100", json!({}))
}

fn error(body: &Value) -> &str {
    body["error"].as_str().unwrap_or_default()
}

// ---- 4.2: who is admitted -------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn only_a_granted_client_places_on_a_shared_account_and_only_where_it_is_named() {
    let rig = rig().await;
    rig.algo().await;

    // The granted client on a shared account named for it: published.
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["cloid"], mine("o-1").as_str());
    assert_eq!(body["repeat"], false);
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["subject"], "exec.orders.hyperliquid.acct");
    assert_eq!(stored[0]["client"], "mcp");
    assert_eq!(
        stored[0]["algo"], "",
        "no algo: the client is named instead"
    );
    assert_eq!(stored[0]["command"], "place");
    assert_eq!(stored[0]["cloid"], mine("o-1").as_str());

    // A client without the grant.
    for client in ["controlboard", "operator", "watcher", "risk"] {
        let (status, body) = rig
            .ask("POST", PATH, Who::Client(client), Some(buy("x-1")))
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{client}: {body}");
    }
    // The granted client on an algo account.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/acct_s2/orders",
            MCP,
            Some(buy("o-2")),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(error(&body).contains("is an algo account"), "{body}");
    // An algo on a shared account.
    let (status, body) = rig
        .ask(
            "POST",
            PATH,
            Who::Token(A1),
            Some(order("a1-r1-1", "buy", "1", "100", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(error(&body).contains("is a shared account"), "{body}");
    // A shared account the configuration does not name the client for.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/acct_s3/orders",
            MCP,
            Some(buy("o-3")),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(error(&body).contains("names mcp for no order"), "{body}");
    // An account galata-exec does not trade.
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/acct_s9/orders",
            MCP,
            Some(buy("o-4")),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Amending, cancelling and cancelling all are refused alike.
    for (method, path) in [
        ("PATCH", "/v1/exec/hyperliquid/acct_s2/orders/o-1"),
        ("DELETE", "/v1/exec/hyperliquid/acct_s2/orders/o-1"),
        ("DELETE", "/v1/exec/hyperliquid/acct_s2/orders"),
    ] {
        let body = (method == "PATCH").then(|| json!({"price": "101"}));
        let (status, _) = rig.ask(method, path, MCP, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
    }
    for (method, path) in [
        ("PATCH", "/v1/exec/hyperliquid/acct/orders/a1-r1-1"),
        ("DELETE", "/v1/exec/hyperliquid/acct/orders/a1-r1-1"),
        ("DELETE", PATH),
    ] {
        let body = (method == "PATCH").then(|| json!({"price": "101"}));
        let (status, _) = rig.ask(method, path, Who::Token(A1), body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}");
    }
    assert_eq!(rig.commands().await.len(), 1, "nothing else was published");

    // The algo's own account still takes its orders, as before.
    std::fs::write(
        rig.dir.path().join("status/exec-hyperliquid.json"),
        serde_json::to_vec(&json!({"heartbeat_ms": now_ms(), "accounts": {
            "acct_s2": {"window_rebuilt": true, "mismatched": []}}}))
        .unwrap(),
    )
    .unwrap();
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/acct_s2/orders",
            Who::Token(A1),
            Some(order("a1-r1-1", "buy", "1", "100", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored[1]["subject"], "exec.orders.hyperliquid.acct_s2");
    assert_eq!(stored[1]["algo"], "a1");
    assert!(
        stored[1].get("client").is_none(),
        "an algo's names no client"
    );
}

// ---- 4.3: a placement -----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_refused_placement_stores_and_publishes_nothing() {
    let rig = rig().await;
    rig.algo().await;
    // 44 BTC at 100 is 4,400 USD, opened by hand.
    rig.positions(&[("BTC", "44")]).await;

    let refused: Vec<(Value, StatusCode, &str)> = vec![
        // Worth 1,200 USD against an order limit of 1,000.
        (
            order("r-1", "buy", "12", "100", json!({})),
            StatusCode::CONFLICT,
            "order_usd",
        ),
        // 700 USD more would leave 5,100 against an instrument limit of 5,000.
        (
            order("r-2", "buy", "7", "100", json!({})),
            StatusCode::CONFLICT,
            "instrument_usd",
        ),
        // Reduce-only for more than the account holds, and on the wrong side.
        (
            order("r-3", "sell", "49", "100", json!({"reduce_only": true})),
            StatusCode::CONFLICT,
            "exceeds the account's position of 44",
        ),
        (
            order("r-4", "buy", "1", "100", json!({"reduce_only": true})),
            StatusCode::CONFLICT,
            "would not reduce",
        ),
        // A buy at 106 with the mid at 100 and a band of 5%.
        (
            order("r-5", "buy", "1", "106", json!({})),
            StatusCode::CONFLICT,
            "price_band",
        ),
        // A sell at 94.
        (
            order("r-6", "sell", "1", "94", json!({})),
            StatusCode::CONFLICT,
            "price_band",
        ),
        // The newest mid is two minutes old; and none was ever held.
        (
            json!({"client_order_id": "r-7", "ticker": "ETH", "side": "buy",
                   "size": "1", "price": "100"}),
            StatusCode::CONFLICT,
            "no current mid of ETH",
        ),
        (
            json!({"client_order_id": "r-8", "ticker": "SOL", "side": "buy",
                   "size": "1", "price": "100"}),
            StatusCode::CONFLICT,
            "no current mid of SOL",
        ),
        // An algo's strategy, and a client's reserved name.
        (
            order("r-9", "buy", "1", "100", json!({"strategy": "s1"})),
            StatusCode::CONFLICT,
            "is algo a1's strategy",
        ),
        (
            order("r-10", "buy", "1", "100", json!({"strategy": "client-mcp"})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "reserved for a client's own orders",
        ),
        // No other order type: a limit order, a take-profit or a stop-loss.
        (
            order("r-11", "sell", "1", "100", json!({"type": "market"})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported",
        ),
        (
            order("r-12", "sell", "1", "100", json!({"type": "stop_limit"})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "unsupported",
        ),
        // An id that is not a token.
        (
            order("r 13", "buy", "1", "100", json!({})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "client_order_id",
        ),
        (
            order("r-14", "buy", "0", "100", json!({})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "`size` is a positive decimal",
        ),
        (
            order("r-15", "hold", "1", "100", json!({})),
            StatusCode::UNPROCESSABLE_ENTITY,
            "`side` is buy or sell",
        ),
    ];
    for (body, status, naming) in &refused {
        let (got, answer) = rig.place(body.clone()).await;
        assert_eq!(got, *status, "{body}: {answer}");
        assert!(error(&answer).contains(naming), "{naming}: {answer}");
    }
    // The band's refusal names the band and the mid.
    let (_, answer) = rig.place(order("r-5", "buy", "1", "106", json!({}))).await;
    assert!(
        error(&answer).contains("5%") && error(&answer).contains("the mid of 100"),
        "{answer}"
    );
    // An amount sent as a number is refused naming the field.
    let (status, answer) = rig
        .place(
            json!({"client_order_id": "r-16", "ticker": "BTC", "side": "buy",
                      "size": 0.05, "price": "100"}),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
    assert!(
        answer.as_str().unwrap_or_default().contains("size"),
        "{answer}"
    );
    // A trigger price is no field of an order here.
    let (status, _) = rig
        .place(order(
            "r-17",
            "sell",
            "1",
            "100",
            json!({"trigger_price": "90"}),
        ))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    assert!(rig.commands().await.is_empty(), "nothing was published");
    for id in ["r-1", "r-2", "r-3", "r-5", "r-7", "r-9", "r-11"] {
        assert_eq!(
            rig.stored_strategy(&mine(id)).await,
            None,
            "{id}: no strategy was stored for an order that was refused"
        );
    }
    // What was refused here left no trace: its id may be used again.
    rig.positions(&[]).await;
    let (status, answer) = rig.place(buy("r-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
    assert_eq!(answer["repeat"], false);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_placement_names_its_strategy_first_and_a_retry_is_a_duplicate() {
    let rig = rig().await;
    rig.algo().await;

    // No strategy named: the venue's name.
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let held = rig.stored_strategy(&mine("o-1")).await.expect("stored");
    assert_eq!(held["strategy"], "hyperliquid");
    assert_eq!(held["by"], "mcp");
    assert_eq!(held["client_order_id"], "o-1");

    // A named strategy, a sell that fills at once or not at all, reduce-only.
    rig.positions(&[("BTC", "3")]).await;
    let (status, body) = rig
        .place(order(
            "o-2",
            "sell",
            "2",
            "99",
            json!({"strategy": "basis-carry", "time_in_force": "ioc", "reduce_only": true,
                   "type": "limit"}),
        ))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(
        rig.stored_strategy(&mine("o-2")).await.unwrap()["strategy"],
        "basis-carry"
    );
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 2);
    let sent = &stored[1];
    assert_eq!(sent["strategy"], "basis-carry");
    assert_eq!(sent["client"], "mcp");
    assert_eq!(sent["side"], "ask");
    assert_eq!(sent["size"], "2");
    assert_eq!(sent["price"], "99");
    assert_eq!(sent["time_in_force"], "ioc");
    assert_eq!(sent["reduce_only"], true);
    assert_eq!(
        sent["venue_reduce_only"], true,
        "a client's reduce-only is sent with the venue's flag"
    );
    // The first carried no flag at all.
    assert!(
        stored[0].get("venue_reduce_only").is_none(),
        "{}",
        stored[0]
    );

    // The strategy was in the bucket before the command was on the stream.
    let store = async_nats::jetstream::new(rig.writer.clone())
        .get_key_value(streams::STRATEGIES_BUCKET)
        .await
        .unwrap();
    let entry = store
        .entry(format!("hyperliquid.acct.cid.{}", mine("o-2")))
        .await
        .unwrap()
        .expect("the entry");
    let stored_at = rig.command_times().await;
    assert!(
        entry.created <= stored_at[1],
        "{:?} after {:?}",
        entry.created,
        stored_at[1]
    );

    // A retry after a lost answer: one order, and the second says so.
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["repeat"], true);
    assert_eq!(body["cloid"], mine("o-1").as_str());
    assert_eq!(rig.commands().await.len(), 2, "nothing was published again");

    // Days later, as a restarted galata-markets would see it: the window
    // remembers the order, and its id still places nothing.
    rig.window(
        "order_updates",
        json!({"cloid": mine("o-9"), "order_id": "501", "by": "exec", "status": "resting",
               "coin": "BTC", "side": "bid", "size": "1", "price": "100", "at_ms": 5}),
    )
    .await;
    let (status, body) = rig.place(buy("o-9")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["repeat"], true);
    assert_eq!(body["status"], "open");
    assert_eq!(rig.commands().await.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_that_reduces_passes_the_instrument_limit_and_reduce_only_both() {
    let rig = rig().await;
    // 80 BTC at 100 is 8,000 USD, above the instrument limit of 5,000.
    rig.positions(&[("BTC", "80")]).await;
    // A sell worth 900 USD leaves the position smaller.
    let (status, body) = rig.place(order("o-1", "sell", "9", "100", json!({}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    // A buy adds to it.
    let (status, body) = rig.place(order("o-2", "buy", "1", "100", json!({}))).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("instrument_usd"), "{body}");
    // Reduce-only for 60 BTC is 6,000 USD, above the order limit too: taken.
    let (status, body) = rig
        .place(order(
            "o-3",
            "sell",
            "60",
            "100",
            json!({"reduce_only": true}),
        ))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    // Flat on a coin: nothing to reduce.
    rig.positions(&[]).await;
    let (status, body) = rig
        .place(order(
            "o-4",
            "sell",
            "1",
            "100",
            json!({"reduce_only": true}),
        ))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("no position to reduce"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_price_inside_the_band_or_behind_the_mid_passes() {
    let rig = rig().await;
    // A band of 5% and a mid of 100: a buy at 104, and one far behind at 50.
    for (id, side, price) in [
        ("o-1", "buy", "104"),
        ("o-2", "buy", "50"),
        ("o-3", "sell", "96"),
        ("o-4", "sell", "500"),
    ] {
        let (status, body) = rig.place(order(id, side, "1", price, json!({}))).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{id}: {body}");
    }
    assert_eq!(rig.commands().await.len(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_limit_refuses_every_order_naming_it() {
    let rig = rig_with(shared(table(None, 60))).await;
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("no instrument_usd limit"), "{body}");
    assert!(rig.commands().await.is_empty());
}

/// `keep-last-status-read`: a client's order is checked against galata-exec's
/// report and the ledger's as last read while they cannot be read for a
/// moment, by what the copy states, and refused once they stay unreadable.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_missing_for_a_moment_refuses_no_client_order() {
    let rig = rig().await;
    let status_dir = rig.dir.path().join("status");
    let gone = || {
        for name in ["exec-hyperliquid.json", "ledger-hyperliquid.json"] {
            let _ = std::fs::remove_file(status_dir.join(name));
        }
    };
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // Missing for a moment: the baseline and galata-exec's heartbeat are the
    // kept copy's.
    gone();
    let (status, body) = rig.place(buy("o-2")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // A kept copy is judged by its own heartbeat: a stopped galata-exec is
    // still stopped.
    rig.reports(Report {
        heartbeat_ms: now_ms() - 120_000,
        ..Report::default()
    });
    let (_, body) = rig.place(buy("o-3")).await;
    assert!(
        error(&body).contains("galata-exec is not running"),
        "{body}"
    );
    gone();
    let (status, body) = rig.place(buy("o-4")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("galata-exec is not running"),
        "{body}"
    );

    // Read well again, then missing until the copy is too old: refused, as
    // with no report.
    rig.reports(Report::default());
    let (status, body) = rig.place(buy("o-5")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    gone();
    let placed = rig.commands().await.len();
    rig.markets.status_files.keep_for(Duration::from_millis(50));
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (status, body) = rig.place(buy("o-6")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(rig.commands().await.len(), placed, "nothing published");
    // The cancel is taken.
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/o-1"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn untrusted_views_stop_new_orders_and_never_a_cancel() {
    let rig = rig().await;
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    rig.resting("o-1").await;

    let cases: Vec<(Report, &str)> = vec![
        (
            Report {
                mismatched: vec!["BTC"],
                ..Report::default()
            },
            "BTC is mismatched",
        ),
        (
            Report {
                heartbeat_ms: now_ms() - 120_000,
                ..Report::default()
            },
            "galata-exec is not running",
        ),
        (
            Report {
                halted: true,
                ..Report::default()
            },
            "halted",
        ),
        (
            Report {
                rebuilt: false,
                ..Report::default()
            },
            "has not recorded the account's positions",
        ),
    ];
    let mut expected = 1;
    for (i, (report, naming)) in cases.into_iter().enumerate() {
        rig.reports(report);
        let (status, body) = rig.place(buy(&format!("g-{i}"))).await;
        assert_eq!(status, StatusCode::CONFLICT, "{naming}: {body}");
        assert!(error(&body).contains(naming), "{naming}: {body}");
        // An amendment is refused as a new order is.
        let (status, body) = rig
            .ask(
                "PATCH",
                &format!("{PATH}/o-1"),
                MCP,
                Some(json!({"price": "99"})),
            )
            .await;
        assert_eq!(status, StatusCode::CONFLICT, "{naming}: {body}");
        assert!(error(&body).contains(naming), "{naming}: {body}");
        assert_eq!(rig.commands().await.len(), expected, "{naming}");
        // The cancel is taken, and so is cancelling all.
        let (status, body) = rig.ask("DELETE", &format!("{PATH}/o-1"), MCP, None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{naming}: {body}");
        let (status, body) = rig.ask("DELETE", PATH, MCP, None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{naming}: {body}");
        // The single cancel is stored once by its id; each cancel-all is new.
        expected += if i == 0 { 2 } else { 1 };
        assert_eq!(rig.commands().await.len(), expected, "{naming}");
    }
    // The ledger's stream of the account down: stated by its own report.
    rig.reports(Report::default());
    std::fs::write(
        rig.dir.path().join("status/ledger-hyperliquid.json"),
        serde_json::to_vec(&json!({"accounts": {"acct": {
            "stream_connected": false, "events": {"fills": {"reach": "unknown"}}}}}))
        .unwrap(),
    )
    .unwrap();
    let (status, body) = rig.place(buy("g-9")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("cannot be trusted"), "{body}");
    assert!(error(&body).contains("is not connected"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_master_whose_old_fills_the_venue_no_longer_serves_still_takes_orders() {
    let rig = rig().await;
    // As a master traded by hand for years reads, for good: its stream
    // connected, and its fills' reach stated lost.
    std::fs::write(
        rig.dir.path().join("status/ledger-hyperliquid.json"),
        serde_json::to_vec(&json!({"accounts": {"acct": {
            "stream_connected": true, "events": {"fills": {"reach": "lost"}}}}}))
        .unwrap(),
    )
    .unwrap();
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn placements_and_amendments_are_rate_limited_and_cancels_are_not() {
    let rig = rig_with(shared(table(Some("5000"), 3))).await;
    for i in 1..=3 {
        let (status, body) = rig.place(buy(&format!("o-{i}"))).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    let (status, body) = rig.place(buy("o-4")).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert!(error(&body).contains("rate_limited"), "{body}");
    assert_eq!(rig.stored_strategy(&mine("o-4")).await, None);
    // An amendment counts against the same rate.
    rig.resting("o-1").await;
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"price": "99", "size": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    // A refused order is not counted, and a cancel is never limited.
    for i in 1..=3 {
        let (status, body) = rig.ask("DELETE", &format!("{PATH}/o-{i}"), MCP, None).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    let (status, _) = rig.ask("DELETE", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(rig.commands().await.len(), 3 + 3 + 1);
}

// ---- 4.4: amend, cancel, cancel all ---------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_client_amends_and_cancels_its_own_orders_alone() {
    let rig = rig().await;
    rig.positions(&[("BTC", "3")]).await;
    // Two orders of the client's rest, one of them reduce-only; the desk's
    // limit order and stop rest beside them, in the ledger's complete set.
    rig.window(
        "order_updates",
        json!({"cloid": mine("o-1"), "order_id": "501", "by": "exec", "status": "resting",
               "coin": "BTC", "side": "bid", "size": "2", "price": "98", "at_ms": 10}),
    )
    .await;
    rig.window(
        "order_updates",
        json!({"cloid": mine("o-2"), "order_id": "502", "by": "exec", "status": "resting",
               "coin": "BTC", "side": "ask", "size": "2", "price": "101",
               "reduce_only": true, "at_ms": 11}),
    )
    .await;
    rig.window(
        "open_orders",
        json!({"as_of_ms": 20, "orders": [
            {"coin": "BTC", "side": "bid", "cloid": mine("o-1"), "order_id": "501",
             "remaining": "1.5", "price": "98"},
            {"coin": "BTC", "side": "ask", "cloid": mine("o-2"), "order_id": "502",
             "remaining": "2", "price": "101"}]}),
    )
    .await;

    // An amendment of the price alone keeps what is left of the order.
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"price": "99"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["command"], "amend");
    assert_eq!(stored[0]["client"], "mcp");
    assert_eq!(stored[0]["cloid"], mine("o-1").as_str());
    assert_eq!(stored[0]["side"], "bid");
    assert_eq!(stored[0]["price"], "99");
    assert_eq!(stored[0]["size"], "1.5");
    assert!(stored[0].get("venue_reduce_only").is_none());
    // The same order amended again within the broker's duplicate window is
    // a command of its own.
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"price": "98.5"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["repeat"], false);
    assert_eq!(rig.commands().await.len(), 2);
    // A reduce-only order keeps the venue's flag when amended.
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-2"),
            MCP,
            Some(json!({"size": "3"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored[2]["venue_reduce_only"], true, "{}", stored[2]);
    assert_eq!(stored[2]["price"], "101");
    // An amendment is held to the limits and the band as an order is.
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"size": "11"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("order_usd"), "{body}");
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"price": "107"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("price_band"), "{body}");

    // One order cancelled by its id.
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/o-1"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored[3]["command"], "cancel");
    assert_eq!(stored[3]["cloid"], mine("o-1").as_str());
    assert_eq!(stored[3]["ticker"], "BTC");

    // Every order of its own: one command naming the client, which
    // galata-exec turns into cancels of the client's numbered orders. No
    // command names the desk's orders, and no route reaches them: an id
    // names only what the client itself placed under it.
    let (status, body) = rig.ask("DELETE", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 5);
    assert_eq!(stored[4]["command"], "cancel_strategy");
    assert_eq!(stored[4]["client"], "mcp");
    for command in &stored {
        let text = command.to_string();
        assert!(!text.contains(DESK) && !text.contains("\"601\""), "{text}");
    }
    for desk in [DESK, "601", "desk-stop"] {
        for method in ["PATCH", "DELETE"] {
            let body = (method == "PATCH").then(|| json!({"price": "99"}));
            let (status, _) = rig.ask(method, &format!("{PATH}/{desk}"), MCP, body).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{method} {desk}");
        }
    }

    // An order no longer open is refused naming its status.
    rig.window(
        "order_updates",
        json!({"cloid": mine("o-2"), "order_id": "502", "by": "venue", "status": "filled",
               "coin": "BTC", "side": "ask", "at_ms": 30}),
    )
    .await;
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-2"),
            MCP,
            Some(json!({"price": "102"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("o-2 is filled"), "{body}");
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/o-2"), MCP, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("o-2 is filled"), "{body}");
    rig.window(
        "order_updates",
        json!({"cloid": mine("o-1"), "order_id": "501", "by": "venue", "status": "canceled",
               "coin": "BTC", "side": "bid", "at_ms": 31}),
    )
    .await;
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"price": "99"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("o-1 is cancelled"), "{body}");
    // One never seen is not found.
    let (status, _) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-77"),
            MCP,
            Some(json!({"price": "99"})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(rig.commands().await.len(), 5, "none of these was published");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_placed_a_moment_ago_is_cancelled_before_the_window_shows_it() {
    let rig = rig().await;
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    // galata-exec has said nothing of it yet.
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/o-1"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored[1]["command"], "cancel");
    assert_eq!(stored[1]["ticker"], "BTC");
    // Its amendment waits for the venue to have it.
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/o-1"),
            MCP,
            Some(json!({"price": "99"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("has not reached the venue yet"),
        "{body}"
    );
}

// ---- 4.5: reading what became of an order ---------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_client_orders_outcome_is_read_by_its_id() {
    let rig = rig().await;
    rig.algo().await;

    // Resting.
    rig.window(
        "order_updates",
        json!({"cloid": mine("rest"), "order_id": "501", "by": "exec", "status": "resting",
               "coin": "BTC", "side": "bid", "size": "2", "price": "98", "at_ms": 10}),
    )
    .await;
    // Filled, in two fills.
    rig.window(
        "order_updates",
        json!({"cloid": mine("fill"), "order_id": "502", "by": "exec", "status": "resting",
               "coin": "BTC", "side": "ask", "size": "2", "price": "101", "at_ms": 11}),
    )
    .await;
    for (trade, price, at) in [("t1", "101", 12), ("t2", "103", 13)] {
        rig.window(
            "fills",
            json!({"coin": "BTC", "side": "ask", "size": "1", "price": price,
                   "cloid": mine("fill"), "order_id": "502", "trade_id": trade, "time_ms": at}),
        )
        .await;
    }
    rig.window(
        "order_updates",
        json!({"cloid": mine("fill"), "order_id": "502", "by": "venue", "status": "filled",
               "coin": "BTC", "side": "ask", "at_ms": 14}),
    )
    .await;
    // Refused by the venue, and by galata-exec before signing.
    rig.window(
        "refusals",
        json!({"cloid": mine("venue-no"), "by": "venue",
               "reason": "Insufficient margin to place order.", "at_ms": 15}),
    )
    .await;
    rig.window(
        "refusals",
        json!({"cloid": mine("exec-no"), "by": "exec",
               "reason": "the order is worth 1200 USD, above the order_usd limit of 1000",
               "at_ms": 16}),
    )
    .await;
    rig.window(
        "open_orders",
        json!({"as_of_ms": 20, "orders": [
            {"coin": "BTC", "side": "bid", "cloid": mine("rest"), "order_id": "501",
             "remaining": "2", "price": "98"}]}),
    )
    .await;

    let read = |id: &'static str| {
        let rig = &rig;
        async move { rig.ask("GET", &format!("{PATH}/{id}"), MCP, None).await }
    };
    let (status, rest) = read("rest").await;
    assert_eq!(status, StatusCode::OK, "{rest}");
    assert_eq!(rest["status"], "open");
    assert_eq!(rest["client_order_id"], "rest");
    assert_eq!(rest["cloid"], mine("rest").as_str());
    assert_eq!(rest["order_id"], "501");
    assert_eq!(rest["filled"], "0");
    assert_eq!(rest["average_price"], Value::Null);
    assert_eq!(rest["remaining"], "2");
    assert_eq!(rest["refused_by"], Value::Null);

    let (status, filled) = read("fill").await;
    assert_eq!(status, StatusCode::OK, "{filled}");
    assert_eq!(filled["status"], "filled");
    assert_eq!(filled["filled"], "2");
    assert_eq!(filled["average_price"], "102");

    let (status, by_venue) = read("venue-no").await;
    assert_eq!(status, StatusCode::OK, "{by_venue}");
    assert_eq!(by_venue["status"], "refused");
    assert_eq!(by_venue["refused_by"], "venue");
    assert_eq!(by_venue["reason"], "Insufficient margin to place order.");
    assert!(!by_venue.to_string().contains("0x1111"), "no address");

    let (status, by_exec) = read("exec-no").await;
    assert_eq!(status, StatusCode::OK, "{by_exec}");
    assert_eq!(by_exec["status"], "refused");
    assert_eq!(by_exec["refused_by"], "exec");
    assert!(
        by_exec["reason"].as_str().unwrap().contains("order_usd"),
        "{by_exec}"
    );

    // One never placed is not found.
    let (status, _) = read("never").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The client's open orders, each with the id it placed it under where
    // galata-markets stored one.
    let (status, open) = rig.ask("GET", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{open}");
    assert_eq!(open["as_of_ms"], 20);
    assert_eq!(open["orders"].as_array().unwrap().len(), 1);
    assert_eq!(open["orders"][0]["cloid"], mine("rest").as_str());
    assert_eq!(open["orders"][0]["client"], "mcp");
    assert_eq!(open["orders"][0]["remaining"], "2");
    assert_eq!(
        open["orders"][0]["client_order_id"],
        Value::Null,
        "this one was not placed through here"
    );
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    rig.window(
        "open_orders",
        json!({"as_of_ms": 30, "orders": [
            {"coin": "BTC", "side": "bid", "cloid": mine("o-1"), "order_id": "510",
             "remaining": "1", "price": "100"}]}),
    )
    .await;
    let (_, open) = rig.ask("GET", PATH, MCP, None).await;
    assert_eq!(open["orders"][0]["client_order_id"], "o-1", "{open}");

    // Only the client that placed it, and the operator, read it.
    for client in ["watcher", "controlboard", "risk"] {
        for path in [format!("{PATH}/rest"), PATH.to_string()] {
            let (status, body) = rig.ask("GET", &path, Who::Client(client), None).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{client} {path}: {body}");
        }
    }
    let (status, _) = rig
        .ask("GET", &format!("{PATH}/rest"), Who::Token(A1), None)
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "an algo reads no client's order"
    );
    let (status, as_operator) = rig
        .ask(
            "GET",
            &format!("{PATH}/fill"),
            Who::Client("operator"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{as_operator}");
    assert_eq!(as_operator["status"], "filled");
    assert_eq!(as_operator["client"], "mcp");
    let (status, as_operator) = rig.ask("GET", PATH, Who::Client("operator"), None).await;
    assert_eq!(status, StatusCode::OK, "{as_operator}");
    assert_eq!(as_operator["orders"][0]["client"], "mcp");
    // An algo account holds no client orders.
    let (status, _) = rig
        .ask(
            "GET",
            "/v1/exec/hyperliquid/acct_s2/orders",
            Who::Client("operator"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _) = rig
        .ask("GET", "/v1/exec/hyperliquid/acct_s2/orders", MCP, None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

// ---- 4.6: an algo's record, and a client's reserved name ------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn an_algos_record_never_names_a_shared_account_and_no_strategy_is_a_clients_name() {
    let rig = rig().await;
    rig.algo().await;
    let op = Who::Client("operator");
    let record = |strategy: &str, alias: &str, token: &str| {
        json!({
            "strategy": strategy, "venue": "hyperliquid", "alias": alias,
            "token_sha256": digest(token.as_bytes()),
            "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
            "limits": {"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"},
        })
    };
    let (_, before) = rig.ask("GET", "/v1/algos/a1", op, None).await;
    assert_eq!(before["alias"], "acct_s2");

    // a1 moved onto the shared master: refused, and it keeps its account.
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/algos/a1/disable",
            Who::Client("controlboard"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, disabled) = rig.ask("GET", "/v1/algos/a1", op, None).await;
    for shared_alias in ["acct", "acct_s3"] {
        let (status, body) = rig
            .ask(
                "PUT",
                "/v1/algos/a1",
                op,
                Some(record("s1", shared_alias, A1)),
            )
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert!(
            error(&body).contains(&format!("hyperliquid/{shared_alias} is a shared account")),
            "{body}"
        );
    }
    let (_, after) = rig.ask("GET", "/v1/algos/a1", op, None).await;
    assert_eq!(after, disabled, "the record is as it was");
    assert_eq!(after["alias"], "acct_s2");
    // A new record naming one is not made.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/algos/a2",
            op,
            Some(record(
                "s2",
                "acct",
                "another-token-0123456789abcdef0123456789abcdef",
            )),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let (status, _) = rig.ask("GET", "/v1/algos/a2", op, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // `client-<name>` is no strategy: not an algo's.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/algos/a1",
            op,
            Some(record("client-mcp", "acct_s2", A1)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        error(&body).contains("reserved for a client's own orders"),
        "{body}"
    );
    let (_, after) = rig.ask("GET", "/v1/algos/a1", op, None).await;
    assert_eq!(after, disabled, "the record is as it was");

    // Nor one an order is moved to, or a strategy renamed to.
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let before = rig.stored_strategy(&mine("o-1")).await.unwrap();
    let cid = mine("o-1");
    for (method, path, body) in [
        (
            "PUT",
            format!("/v1/strategies/hyperliquid/acct/client-ids/{cid}"),
            json!({"strategy": "client-mcp"}),
        ),
        (
            "PUT",
            format!("/v1/strategies/hyperliquid/acct/client-ids/{DESK}"),
            json!({"strategy": "client-other"}),
        ),
        (
            "PUT",
            "/v1/strategies/hyperliquid/acct/orders/601".to_string(),
            json!({"strategy": "client-mcp"}),
        ),
        (
            "POST",
            "/v1/strategies/hyperliquid/acct/rename".to_string(),
            json!({"from": "hyperliquid", "to": "client-mcp"}),
        ),
    ] {
        let (status, answer) = rig.ask(method, &path, op, Some(body)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{path}: {answer}");
        assert!(
            error(&answer).contains("reserved for a client's own orders"),
            "{path}: {answer}"
        );
    }
    assert_eq!(
        rig.stored_strategy(&mine("o-1")).await.unwrap(),
        before,
        "the overrides are as they were"
    );
    assert_eq!(rig.stored_strategy(DESK).await, None);
    // A name that merely starts like one is a strategy as any other.
    let (status, answer) = rig
        .ask(
            "PUT",
            &format!("/v1/strategies/hyperliquid/acct/client-ids/{DESK}"),
            op,
            Some(json!({"strategy": "clients"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{answer}");

    // The operator halts a shared account as it halts an algo account.
    let (status, body) = rig
        .ask("POST", "/v1/exec/hyperliquid/acct/halt", op, None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["halted"], true);
    let (status, _) = rig
        .ask("POST", "/v1/exec/hyperliquid/acct/halt", MCP, None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "the client halts nothing");
    let (status, _) = rig
        .ask("POST", "/v1/exec/hyperliquid/acct/resume", op, None)
        .await;
    assert_eq!(status, StatusCode::OK);
}

// ---- 4.7: the documentation's own requests --------------------------------------------

/// One `curl` of the documentation: its method, its path after `$E`, its body.
fn documented() -> (Vec<(String, String, Option<Value>)>, Value) {
    let doc = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../docs/galata-markets.md"
    ))
    .unwrap();
    let from = doc
        .find("## Real orders by hand: a client on a shared account")
        .expect("the section");
    let section = &doc[from..from + doc[from..].find("\n## Algos").expect("its end")];
    let block = |fence: &str| {
        let at = section.find(fence).expect("the block") + fence.len();
        section[at..at + section[at..].find("```").unwrap()].to_string()
    };
    // One request from each `curl` to the next, continuation lines and a
    // body's own line breaks included.
    let shell = block("```sh\n").replace("\\\n", " ");
    let mut requests = Vec::new();
    for line in format!("\n{shell}").split("\ncurl ").skip(1) {
        let method = line
            .split_once("-X ")
            .map_or("GET", |(_, rest)| rest.split(' ').next().unwrap());
        let path = line.split_once("\"$E").expect("a path under $E").1;
        let path = &path[..path.find('"').unwrap()];
        let body = line.split_once("-d '").map(|(_, rest)| {
            serde_json::from_str(&rest[..rest.find('\'').unwrap()]).expect("a JSON body")
        });
        requests.push((method.to_string(), path.to_string(), body));
    }
    let answer = serde_json::from_str(&block("```json\n")).expect("the documented answer");
    (requests, answer)
}

#[tokio::test(flavor = "multi_thread")]
async fn every_request_the_documentation_shows_is_taken_as_it_says() {
    let (requests, answer) = documented();
    let shown: Vec<(&str, &str)> = requests
        .iter()
        .map(|(method, path, _)| (method.as_str(), path.as_str()))
        .collect();
    assert_eq!(
        shown,
        [
            ("POST", "/orders"),
            ("POST", "/orders"),
            ("PATCH", "/orders/o-1"),
            ("DELETE", "/orders/o-1"),
            ("DELETE", "/orders"),
            ("GET", "/orders/o-2"),
            ("GET", "/orders"),
        ],
        "the requests docs/galata-markets.md shows"
    );

    let rig = rig().await;
    // The documented sell only reduces: the account holds a position to reduce.
    rig.positions(&[("BTC", "3")]).await;
    let mut read = Value::Null;
    for (method, path, body) in &requests {
        if method == "PATCH" {
            // galata-exec has reported the order resting by then.
            rig.resting("o-1").await;
        }
        let (status, got) = rig
            .ask(
                method,
                &format!("/v1/exec/hyperliquid/acct{path}"),
                MCP,
                body.clone(),
            )
            .await;
        let expected = if method == "GET" {
            StatusCode::OK
        } else {
            StatusCode::ACCEPTED
        };
        assert_eq!(status, expected, "{method} {path}: {got}");
        if method != "GET" {
            assert_eq!(got["stored"], true, "{method} {path}: {got}");
            assert_eq!(got["repeat"], false, "{method} {path}: {got}");
        } else if path == "/orders/o-2" {
            read = got;
        } else {
            assert!(got["orders"].is_array() && got.get("as_of_ms").is_some());
        }
    }
    // The answer it shows has the fields an answer has, and no other.
    let keys = |v: &Value| -> Vec<String> { v.as_object().unwrap().keys().cloned().collect() };
    assert_eq!(keys(&answer), keys(&read), "the documented answer's fields");
    assert_eq!(read["client_order_id"], answer["client_order_id"]);
    // The published commands are the documented ones.
    let stored = rig.commands().await;
    let kinds: Vec<&str> = stored
        .iter()
        .map(|c| c["command"].as_str().unwrap())
        .collect();
    assert_eq!(
        kinds,
        ["place", "place", "amend", "cancel", "cancel_strategy"]
    );
    assert_eq!(stored[1]["strategy"], "basis-carry");
    assert_eq!(stored[1]["time_in_force"], "ioc");
}

// ---- protective orders (add-exec-protective-orders) --------------------------------

/// A take-profit or stop-loss on BTC at `price`, on the position held.
fn protect(id: &str, kind: &str, price: &str) -> Value {
    json!({"client_order_id": id, "ticker": "BTC", "type": kind, "trigger_price": price})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_granted_client_places_a_stop_and_a_take_profit_on_a_held_position() {
    let rig = rig().await;
    // 80 BTC at a mid of 100 is 8,000 USD: above the order limit of 1,000
    // and the instrument limit of 5,000.
    rig.positions(&[("BTC", "80")]).await;

    // A stop 20% under the mid: far outside the 5% band, and not refused by
    // it or by either limit.
    let (status, body) = rig.place(protect("sl-1", "stop_loss", "80")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = rig.place(protect("tp-1", "take_profit", "120")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let stored = rig.commands().await;
    assert_eq!(stored.len(), 2);
    let stop = &stored[0];
    // Under the schema a reader from before triggers refuses.
    assert_eq!(stop["schema"], 2);
    assert_eq!(stop["command"], "place");
    assert_eq!(stop["client"], "mcp");
    assert_eq!(stop["cloid"], mine("sl-1"));
    assert_eq!(stop["trigger"], json!({"kind": "stop_loss", "price": "80"}));
    // The side that closes a long, no size of its own, reduce-only.
    assert_eq!(stop["side"], "ask");
    assert_eq!(stop["size"], "0");
    assert_eq!(stop["venue_reduce_only"], true);
    assert_eq!(
        stored[1]["trigger"],
        json!({"kind": "take_profit", "price": "120"})
    );
    // A plain order beside them is still written as it always was.
    let (status, body) = rig.place(order("o-1", "sell", "1", "100", json!({}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let plain = &rig.commands().await[2];
    assert_eq!(plain["schema"], 1);
    assert!(plain.get("trigger").is_none() && plain.get("attached").is_none());

    // Each on its own side of the mid.
    let (status, body) = rig.place(protect("sl-2", "stop_loss", "101")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("a stop-loss on a long position must be below the mid of 100"),
        "{body}"
    );
    let (status, body) = rig.place(protect("tp-2", "take_profit", "99")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("must be above the mid"), "{body}");

    // It states no size, price or time in force, and needs its trigger price.
    for (field, value) in [("size", "1"), ("price", "80"), ("time_in_force", "gtc")] {
        let mut body = protect("sl-3", "stop_loss", "80");
        body[field] = json!(value);
        let (status, answer) = rig.place(body).await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{field}: {answer}"
        );
        assert!(error(&answer).contains(field), "{answer}");
    }
    let (status, body) = rig
        .place(json!({"client_order_id": "sl-4", "ticker": "BTC", "type": "stop_loss"}))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    // A side that would add to the position is refused; the closing side passes.
    let mut wrong = protect("sl-5", "stop_loss", "80");
    wrong["side"] = json!("buy");
    let (status, body) = rig.place(wrong).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("would not close"), "{body}");

    // A short: the stop is a buy, above the mid.
    rig.positions(&[("BTC", "-3")]).await;
    let (status, body) = rig.place(protect("sl-6", "stop_loss", "110")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await.last().unwrap()["side"], "bid");
    let (status, body) = rig.place(protect("sl-7", "stop_loss", "95")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("short position must be above"),
        "{body}"
    );

    // Nothing refused was published.
    assert_eq!(rig.commands().await.len(), 4);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_trigger_needs_a_position_a_current_mid_and_an_account_not_halted() {
    let rig = rig().await;
    // Flat: nothing to protect.
    let (status, body) = rig.place(protect("sl-1", "stop_loss", "80")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("no position to protect"), "{body}");

    // ETH's newest quote is two minutes old.
    rig.positions(&[("BTC", "2"), ("ETH", "1")]).await;
    let (status, body) = rig
        .place(json!({"client_order_id": "tp-1", "ticker": "ETH",
                      "type": "take_profit", "trigger_price": "120"}))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("no_mid"), "{body}");

    // A stop of the client's rests; then the account is halted.
    rig.window(
        "order_updates",
        json!({"cloid": mine("sl-0"), "order_id": "601", "by": "exec", "status": "resting",
               "coin": "BTC", "side": "ask", "size": "0", "price": "80",
               "reduce_only": true, "trigger": "stop_loss", "at_ms": 10}),
    )
    .await;
    rig.reports(Report {
        halted: true,
        ..Report::default()
    });
    // A new stop and a moved one are refused as halted.
    let (status, body) = rig.place(protect("sl-2", "stop_loss", "80")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("halted"), "{body}");
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/sl-0"),
            MCP,
            Some(json!({"price": "85"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("halted"), "{body}");
    assert!(rig.commands().await.is_empty());
    // A cancel is taken.
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/sl-0"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await[0]["command"], "cancel");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_entry_carries_its_take_profit_and_stop_loss_in_one_command() {
    let rig = rig().await;
    let with = |id: &str, side: &str, extra: Value| order(id, side, "1", "100", extra);
    let (status, body) = rig
        .place(with(
            "e-1",
            "buy",
            json!({"take_profit": "105", "stop_loss": "97"}),
        ))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(
        stored.len(),
        1,
        "one command, the entry and what it carries"
    );
    assert_eq!(stored[0]["schema"], 2);
    assert_eq!(stored[0]["side"], "bid");
    assert_eq!(stored[0]["size"], "1");
    assert_eq!(
        stored[0]["attached"],
        json!({"take_profit": "105", "stop_loss": "97"})
    );
    assert!(stored[0].get("trigger").is_none());
    // One alone.
    let (status, body) = rig
        .place(with("e-2", "sell", json!({"stop_loss": "103"})))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(
        rig.commands().await[1]["attached"],
        json!({"stop_loss": "103"})
    );

    // Each on its side of the entry's own price.
    for (id, side, extra, says) in [
        (
            "e-3",
            "buy",
            json!({"take_profit": "99"}),
            "must be above the entry's price of 100",
        ),
        (
            "e-4",
            "buy",
            json!({"stop_loss": "101"}),
            "must be below the entry's price of 100",
        ),
        (
            "e-5",
            "sell",
            json!({"take_profit": "101"}),
            "must be below the entry's price of 100",
        ),
    ] {
        let (status, body) = rig.place(with(id, side, extra)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{id}: {body}");
        assert!(error(&body).contains(says), "{id}: {body}");
    }
    // The entry is a limit order still: the band holds its own price.
    let (status, body) = rig
        .place(order(
            "e-6",
            "buy",
            "1",
            "110",
            json!({"take_profit": "120"}),
        ))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("price_band"), "{body}");
    // A trigger price belongs to a take_profit or stop_loss, not to a limit.
    let (status, body) = rig
        .place(with("e-7", "buy", json!({"trigger_price": "105"})))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(rig.commands().await.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_triggers_price_is_amended_in_place_and_read_back() {
    let rig = rig().await;
    rig.positions(&[("BTC", "3")]).await;
    let stop = |status: &str, price: &str, at: u64| {
        json!({"cloid": mine("sl-1"), "order_id": "601", "by": "exec", "status": status,
               "coin": "BTC", "side": "ask", "size": "0", "price": price,
               "reduce_only": true, "trigger": "stop_loss", "at_ms": at})
    };
    rig.window("order_updates", stop("resting", "80", 10)).await;

    let path = format!("{PATH}/sl-1");
    let (status, body) = rig
        .ask("PATCH", &path, MCP, Some(json!({"price": "85"})))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 1, "one amendment, and no cancel");
    assert_eq!(stored[0]["command"], "amend");
    assert_eq!(stored[0]["schema"], 2);
    assert_eq!(stored[0]["trigger"], "stop_loss");
    assert_eq!(stored[0]["price"], "85");
    assert_eq!(stored[0]["size"], "0");
    assert_eq!(stored[0]["venue_reduce_only"], true);

    // As galata-exec reports the amendment, the order reads at its new price.
    rig.window("order_updates", stop("amended", "85", 20)).await;
    let (status, body) = rig.ask("GET", &path, MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "waiting");
    assert_eq!(body["type"], "stop_loss");
    assert_eq!(body["trigger_price"], "85");

    // To the wrong side of the mid, and with a size: refused.
    let (status, body) = rig
        .ask("PATCH", &path, MCP, Some(json!({"price": "101"})))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("must be below the mid"), "{body}");
    let (status, body) = rig
        .ask(
            "PATCH",
            &path,
            MCP,
            Some(json!({"price": "85", "size": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(rig.commands().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_all_leaves_the_clients_protective_orders_unless_asked() {
    let rig = rig().await;
    rig.window(
        "open_orders",
        json!({"as_of_ms": 20, "orders": [
            {"coin": "BTC", "side": "bid", "cloid": mine("o-1"), "order_id": "501",
             "remaining": "1", "price": "98"},
            {"coin": "BTC", "side": "ask", "cloid": mine("sl-1"), "order_id": "601",
             "price": "80", "trigger": "stop_loss"}]}),
    )
    .await;
    let (status, body) = rig.ask("DELETE", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["protective_left"], 1);
    assert_eq!(body["protective_included"], false);
    let (status, body) = rig
        .ask("DELETE", &format!("{PATH}?protective=true"), MCP, None)
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["protective_left"], 0);
    assert_eq!(body["protective_included"], true);
    let stored = rig.commands().await;
    assert_eq!(stored[0]["command"], "cancel_strategy");
    assert_eq!(stored[0]["schema"], 1);
    assert_eq!(stored[1]["command"], "cancel_strategy_protective");
    assert_eq!(stored[1]["schema"], 2);

    // The open list marks the waiting stop as what it is.
    let (status, body) = rig.ask("GET", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let listed = body["orders"].as_array().unwrap();
    assert_eq!(listed.len(), 2);
    assert_eq!(listed[0]["type"], "limit");
    assert_eq!(listed[1]["type"], "stop_loss");
    assert_eq!(listed[1]["trigger_price"], "80");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_triggers_outcome_says_what_became_of_it_and_who_ended_it() {
    let rig = rig().await;
    let stop = |id: &str, oid: &str, by: &str, status: &str, at: u64| {
        json!({"cloid": mine(id), "order_id": oid, "by": by, "status": status,
               "coin": "BTC", "side": "ask", "size": "0", "price": "80",
               "reduce_only": true, "trigger": "stop_loss", "at_ms": at})
    };
    let venue = |id: &str, oid: &str, status: &str, at: u64| {
        json!({"cloid": mine(id), "order_id": oid, "by": "venue", "status": status,
               "coin": "BTC", "side": "ask", "at_ms": at})
    };
    // Waiting.
    rig.window("order_updates", stop("wait", "601", "exec", "resting", 10))
        .await;
    // Triggered, and filled at market.
    rig.window("order_updates", stop("hit", "602", "exec", "resting", 11))
        .await;
    rig.window("order_updates", venue("hit", "602", "triggered", 12))
        .await;
    rig.window(
        "fills",
        json!({"coin": "BTC", "side": "ask", "size": "3", "price": "79.5",
               "cloid": mine("hit"), "order_id": "602", "trade_id": "t1", "time_ms": 13}),
    )
    .await;
    rig.window("order_updates", venue("hit", "602", "filled", 14))
        .await;
    // Cancelled by the client, through galata-exec; the venue reports it too.
    rig.window("order_updates", stop("mine", "603", "exec", "resting", 15))
        .await;
    let mut cancelled = stop("mine", "603", "exec", "cancelled", 16);
    cancelled["reason"] = json!("client");
    rig.window("order_updates", cancelled).await;
    rig.window("order_updates", venue("mine", "603", "canceled", 17))
        .await;
    // Cancelled by the venue, when the position closed elsewhere.
    rig.window(
        "order_updates",
        stop("theirs", "604", "exec", "resting", 18),
    )
    .await;
    rig.window(
        "order_updates",
        venue("theirs", "604", "reduceOnlyCanceled", 19),
    )
    .await;

    let read = |id: &'static str| {
        let rig = &rig;
        async move {
            let (status, body) = rig.ask("GET", &format!("{PATH}/{id}"), MCP, None).await;
            assert_eq!(status, StatusCode::OK, "{id}: {body}");
            body
        }
    };
    let waiting = read("wait").await;
    assert_eq!(waiting["status"], "waiting");
    assert_eq!(waiting["type"], "stop_loss");
    assert_eq!(waiting["trigger_price"], "80");
    let hit = read("hit").await;
    assert_eq!(hit["status"], "filled");
    assert_eq!(hit["filled"], "3");
    assert_eq!(hit["average_price"], "79.5");
    let mine_ = read("mine").await;
    assert_eq!(mine_["status"], "cancelled");
    assert_eq!(mine_["cancelled_by"], "client");
    let theirs = read("theirs").await;
    assert_eq!(theirs["status"], "cancelled");
    assert_eq!(theirs["cancelled_by"], "venue");
    assert_eq!(theirs["cancel_reason"], "reduceOnlyCanceled");

    // Another client reads none of it.
    let (status, body) = rig
        .ask("GET", &format!("{PATH}/wait"), Who::Client("watcher"), None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algo_is_refused_a_trigger_as_unsupported_and_nothing_is_published() {
    let rig = rig().await;
    rig.algo().await;
    let on = "/v1/exec/hyperliquid/acct_s2/orders";
    for body in [
        json!({"client_order_id": "a1-1-1", "ticker": "BTC",
               "type": "stop_loss", "trigger_price": "80"}),
        json!({"client_order_id": "a1-1-2", "ticker": "BTC", "side": "buy",
               "size": "1", "price": "100", "take_profit": "105"}),
    ] {
        let (status, answer) = rig.ask("POST", on, Who::Token(A1), Some(body)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
        assert!(error(&answer).contains("unsupported"), "{answer}");
    }
    assert!(rig.commands().await.is_empty());
}

// ---- add-exec-twap-orders: a TWAP from a granted client ------------------------------

/// `mcp`'s table with a TWAP limit, or none.
fn twap_table(twap_usd: Option<&str>) -> ClientTable {
    ClientTable {
        twap_usd: twap_usd.map(str::to_string),
        ..table(Some("5000"), 60)
    }
}

/// A TWAP on BTC: `size` over `minutes`, worth `size * 100` USD at the mid.
fn twap(id: &str, side: &str, size: &str, minutes: u32) -> Value {
    json!({"client_order_id": id, "ticker": "BTC", "type": "twap",
           "side": side, "size": size, "minutes": minutes})
}

#[tokio::test(flavor = "multi_thread")]
async fn a_granted_client_places_a_twap_and_nothing_of_a_limit_order() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    // 50 BTC at a mid of 100 is 5,000 USD: far above the order limit of
    // 1,000, which a TWAP is not held to, and at the instrument limit.
    let (status, body) = rig.place(twap("tw-1", "buy", "50", 60)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 1);
    let t = &stored[0];
    // Under the schema a reader from before TWAPs refuses.
    assert_eq!(t["schema"], 3);
    assert_eq!(t["command"], "place_twap");
    assert_eq!(t["client"], "mcp");
    assert_eq!(t["cloid"], mine("tw-1"));
    assert_eq!(t["side"], "bid");
    assert_eq!(t["size"], "50");
    assert_eq!(t["minutes"], 60);
    // Valued at the mid, for galata-exec to check again by the same figure.
    assert_eq!(t["mid"], "100");
    assert!(t.get("price").is_none(), "{t}");
    // Its strategy is stored by its id first, as any client order's.
    assert_eq!(t["strategy"], "hyperliquid");

    // It states nothing of a limit order, and states its minutes.
    for (field, value) in [
        ("price", json!("100")),
        ("time_in_force", json!("gtc")),
        ("trigger_price", json!("90")),
        ("take_profit", json!("110")),
        ("stop_loss", json!("90")),
    ] {
        let mut body = twap("tw-2", "buy", "1", 60);
        body[field] = value;
        let (status, answer) = rig.place(body).await;
        assert_eq!(
            status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{field}: {answer}"
        );
        assert!(error(&answer).contains(field), "{answer}");
    }
    let mut no_minutes = twap("tw-3", "buy", "1", 60);
    no_minutes.as_object_mut().unwrap().remove("minutes");
    let (status, body) = rig.place(no_minutes).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(error(&body).contains("minutes"), "{body}");
    // And a limit order states no minutes.
    let (status, body) = rig
        .place(order("o-1", "buy", "1", "100", json!({"minutes": 60})))
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // Nothing refused was published.
    assert_eq!(rig.commands().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twap_is_held_to_the_venues_bounds_its_own_limit_and_a_current_mid() {
    let rig = rig_with(shared(twap_table(Some("1000")))).await;
    // Outside the venue's bounds.
    for minutes in [2, 1441] {
        let (status, body) = rig.place(twap("tw-1", "buy", "1", minutes)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{minutes}: {body}");
        assert!(error(&body).contains("bounds of 5 to 1440"), "{body}");
    }
    // 11 BTC at 100 is 1,100: above the TWAP limit of 1,000.
    let (status, body) = rig.place(twap("tw-2", "buy", "11", 60)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("twap_usd limit of 1000"), "{body}");
    // ETH's newest quote is two minutes old.
    let mut eth = twap("tw-3", "buy", "1", 60);
    eth["ticker"] = json!("ETH");
    let (status, body) = rig.place(eth).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("no_mid"), "{body}");
    assert!(rig.commands().await.is_empty());
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_twap_limit_the_client_places_no_twap_and_its_other_orders_still() {
    let rig = rig_with(shared(twap_table(None))).await;
    let (status, body) = rig.place(twap("tw-1", "buy", "1", 60)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("no twap_usd limit"), "{body}");
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reduce_only_twap_is_held_to_the_position_and_to_no_limit() {
    let rig = rig_with(shared(twap_table(Some("1000")))).await;
    // 80 BTC at 100 is 8,000: above every limit.
    rig.positions(&[("BTC", "80")]).await;
    let mut close = twap("tw-1", "sell", "60", 60);
    close["reduce_only"] = json!(true);
    let (status, body) = rig.place(close).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await[0]["venue_reduce_only"], true);
    let mut too_much = twap("tw-2", "sell", "90", 60);
    too_much["reduce_only"] = json!(true);
    let (status, body) = rig.place(too_much).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("exceeds the account's position"),
        "{body}"
    );
    let mut wrong_side = twap("tw-3", "buy", "1", 60);
    wrong_side["reduce_only"] = json!(true);
    let (status, body) = rig.place(wrong_side).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("would not reduce"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_instrument_limit_counts_a_running_twap_and_holds_a_twap_whole() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    // 60 BTC at 100 is 6,000: within the TWAP limit, above the instrument
    // limit of 5,000 whole.
    let (status, body) = rig.place(twap("tw-1", "buy", "60", 60)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("instrument_usd limit of 5000"),
        "{body}"
    );

    // A running buy TWAP of mcp's with 45 BTC (4,500) still to fill.
    rig.window(
        "open_orders",
        json!({"as_of_ms": now_ms(), "orders": [
            {"coin": "BTC", "side": "bid", "cloid": mine("tw-0"), "order_id": "4321",
             "remaining": "45", "twap": true}]}),
    )
    .await;
    // A buy of 9 (900) would leave 5,400 possible.
    let (status, body) = rig.place(order("o-1", "buy", "9", "100", json!({}))).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("instrument_usd limit of 5000"),
        "{body}"
    );
    // And so would another TWAP of 9.
    let (status, body) = rig.place(twap("tw-2", "buy", "9", 60)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        error(&body).contains("instrument_usd limit of 5000"),
        "{body}"
    );
    // A sell is not counted with it.
    let (status, body) = rig.place(order("o-2", "sell", "9", "100", json!({}))).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twap_counts_once_against_the_rate_and_is_refused_while_halted() {
    let rig = rig_with(shared(ClientTable {
        orders_per_minute: 2,
        ..twap_table(Some("10000"))
    }))
    .await;
    let (status, body) = rig.place(twap("tw-1", "buy", "1", 60)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = rig.place(buy("o-1")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = rig.place(twap("tw-2", "buy", "1", 60)).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");

    rig.reports(Report {
        halted: true,
        ..Report::default()
    });
    let (status, body) = rig.place(twap("tw-3", "buy", "1", 60)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("halted"), "{body}");
    assert_eq!(rig.commands().await.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algo_and_a_venue_that_runs_no_twap_are_refused_one_as_unsupported() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    rig.algo().await;
    let (status, answer) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/acct_s2/orders",
            Who::Token(A1),
            Some(twap("a1-1-1", "buy", "1", 60)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
    assert!(error(&answer).contains("unsupported"), "{answer}");
    let (status, answer) = rig
        .ask(
            "POST",
            "/v1/exec/derive-xyz/acct/orders",
            MCP,
            Some(twap("tw-1", "buy", "1", 60)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
    assert!(error(&answer).contains("derive-xyz runs none"), "{answer}");
    assert!(rig.commands().await.is_empty());
}

/// As galata-exec: `mcp`'s TWAP `id` running on BTC, `left` of `size` to fill.
async fn running_twap(rig: &Rig, id: &str, size: &str, left: &str) {
    rig.window(
        "order_updates",
        json!({"cloid": mine(id), "order_id": "4321", "by": "exec", "status": "running",
               "coin": "BTC", "side": "bid", "size": size, "twap": true, "minutes": 60,
               "at_ms": 10}),
    )
    .await;
    rig.window(
        "open_orders",
        json!({"as_of_ms": now_ms(), "orders": [
            {"coin": "BTC", "side": "bid", "cloid": mine(id), "order_id": "4321",
             "remaining": left, "twap": true}]}),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twap_is_cancelled_by_its_id_and_never_amended() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    running_twap(&rig, "tw-1", "2", "1.5").await;

    // An amendment is refused as unsupported.
    let (status, body) = rig
        .ask(
            "PATCH",
            &format!("{PATH}/tw-1"),
            MCP,
            Some(json!({"size": "3"})),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(error(&body).contains("not amended"), "{body}");
    assert!(rig.commands().await.is_empty());

    // A cancel is the venue's TWAP cancel, named by its client id.
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/tw-1"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["command"], "cancel_twap");
    assert_eq!(stored[0]["schema"], 3);
    assert_eq!(stored[0]["cloid"], mine("tw-1"));
    assert_eq!(stored[0]["ticker"], "BTC");

    // A TWAP placed a moment ago, before the window lists it, is cancelled as
    // one too.
    let (status, body) = rig.place(twap("tw-2", "buy", "1", 60)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/tw-2"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await[2]["command"], "cancel_twap");

    // A TWAP galata never recorded, as one started on the venue's site, is
    // not found, and nothing is published for it.
    let (status, body) = rig
        .ask("DELETE", &format!("{PATH}/by-hand"), MCP, None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(rig.commands().await.len(), 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_all_stops_the_clients_running_twaps_and_says_how_many() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    running_twap(&rig, "tw-1", "2", "1.5").await;
    let (status, body) = rig.ask("DELETE", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["twaps_cancelled"], 1, "{body}");
    assert_eq!(rig.commands().await[0]["command"], "cancel_strategy");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twaps_outcome_and_the_running_list_say_what_it_is() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    running_twap(&rig, "tw-1", "2", "1.5").await;
    rig.window(
        "fills",
        json!({"cloid": mine("tw-1"), "order_id": "9001", "coin": "BTC", "side": "bid",
               "size": "0.5", "price": "100", "fee": "0", "time_ms": 20, "trade_id": "1"}),
    )
    .await;

    let (status, body) = rig.ask("GET", &format!("{PATH}/tw-1"), MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["type"], "twap", "{body}");
    assert_eq!(body["status"], "running", "{body}");
    assert_eq!(body["size"], "2", "{body}");
    assert_eq!(body["minutes"], 60, "{body}");
    assert_eq!(body["filled"], "0.5", "{body}");
    assert_eq!(body["average_price"], "100", "{body}");

    let (status, body) = rig.ask("GET", PATH, MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let listed = &body["orders"][0];
    assert_eq!(listed["type"], "twap", "{body}");
    assert_eq!(listed["remaining"], "1.5", "{body}");

    // Finished by the venue: no longer open, and not cancelled again.
    rig.window(
        "order_updates",
        json!({"cloid": mine("tw-1"), "order_id": "4321", "by": "exec", "status": "finished",
               "coin": "BTC", "side": "bid", "size": "2", "twap": true, "minutes": 60,
               "at_ms": 30}),
    )
    .await;
    rig.window("open_orders", json!({"as_of_ms": now_ms(), "orders": []}))
        .await;
    let (status, body) = rig.ask("GET", &format!("{PATH}/tw-1"), MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "finished", "{body}");
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/tw-1"), MCP, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("finished"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twap_cancel_is_taken_while_halted() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    running_twap(&rig, "tw-1", "2", "1.5").await;
    rig.reports(Report {
        halted: true,
        ..Report::default()
    });
    let (status, body) = rig.ask("DELETE", &format!("{PATH}/tw-1"), MCP, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await[0]["command"], "cancel_twap");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_twap_refused_or_cancelled_says_who_and_another_client_reads_none() {
    let rig = rig_with(shared(twap_table(Some("10000")))).await;
    // Refused by galata-exec before it was signed.
    rig.window(
        "refusals",
        json!({"cloid": mine("tw-1"), "by": "exec",
               "reason": "the TWAP is worth 20000 USD at the mid, above the twap_usd limit",
               "at_ms": 10}),
    )
    .await;
    let (status, body) = rig.ask("GET", &format!("{PATH}/tw-1"), MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "refused", "{body}");
    assert_eq!(body["refused_by"], "exec", "{body}");

    // Cancelled by the client.
    running_twap(&rig, "tw-2", "2", "2").await;
    rig.window(
        "order_updates",
        json!({"cloid": mine("tw-2"), "order_id": "4321", "by": "exec", "status": "cancelled",
               "reason": "client", "coin": "BTC", "side": "bid", "size": "2", "twap": true,
               "minutes": 60, "at_ms": 40}),
    )
    .await;
    let (status, body) = rig.ask("GET", &format!("{PATH}/tw-2"), MCP, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "cancelled", "{body}");
    assert_eq!(body["type"], "twap", "{body}");
    assert_eq!(body["cancelled_by"], "client", "{body}");

    // The watcher reads no client's order.
    let (status, body) = rig
        .ask("GET", &format!("{PATH}/tw-2"), Who::Client("watcher"), None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
}

// ---- add-telegram-app: the owner's order actions, by the venue's id (task 4.1)

/// `mcp`, the desk and the Telegram app each named for the shared master.
fn owners_rules() -> Shared {
    Shared::resolve(
        "hyperliquid",
        &["acct_s2".to_string()],
        &["acct".to_string(), "acct_s3".to_string()],
        &BTreeMap::from([
            ("mcp".to_string(), table(Some("5000"), 60)),
            ("desk".to_string(), table(Some("5000"), 60)),
            ("telegram".to_string(), table(Some("5000"), 60)),
        ]),
    )
    .unwrap()
}

/// The venue's id of the order placed on the venue by hand.
const HAND: &str = "9100";
/// The venue's id of `mcp`'s order.
const MCPS: &str = "9101";
/// The venue's id of an algo's order, as if one had reached the master.
const ALGOS: &str = "9102";

impl Rig {
    /// As the ledger: the master's open orders. A buy placed on the venue,
    /// a sell of `mcp`'s, both resting at 100.5 and 101, and a buy bearing an
    /// algo's mark.
    async fn listed(&self) {
        use galata_wire::{Kind, Order, Side, StateSet};
        let algo = galata_wire::algo_id::AlgoId {
            number: 7,
            run: 1,
            seq: 1,
        }
        .to_cloid();
        let order = |oid: &str, cloid: Option<String>, side: Side, price: &str| {
            Event::Order(Order {
                instrument_venue: None,
                dex: None,
                market: "BTC".into(),
                side,
                order_id: oid.into(),
                client_id: cloid,
                order_type: "Limit".into(),
                trigger_type: None,
                is_trigger: Some(false),
                position_tpsl: Some(false),
                size: Some(n("1")),
                remaining: Some(n("1")),
                limit_price: Some(n(price)),
                trigger_price: None,
                trigger_condition: None,
                reduce_only: Some(false),
                time_in_force: Some("Gtc".into()),
                status: None,
                placed_micros: Some(galata_markets::now_micros()),
                strategy: None,
                reason: None,
            })
        };
        let rows = vec![
            order(HAND, None, Side::Bid, "99"),
            order(MCPS, Some(mine("o-9")), Side::Ask, "101"),
            order(ALGOS, Some(algo), Side::Bid, "98"),
        ];
        let at = galata_markets::now_micros();
        let envelope = Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            Account::new("acct").unwrap(),
            Some(at),
            at,
            Event::StateSet(StateSet::of(Kind::Orders, rows).unwrap()),
        );
        let js =
            async_nats::jetstream::new(support::connect(&self.broker, support::TEST_LEDGER).await);
        js.publish(
            "accounts.hyperliquid.acct.orders",
            galata_broker::encode(&envelope).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
    }
}

fn venue_order(oid: &str) -> String {
    format!("/v1/exec/hyperliquid/acct/venue-orders/{oid}")
}

/// `shared-account-orders`, "The owner's clients act on any non-algo order of
/// a shared account": an order placed on the venue is cancelled, and another
/// client's amended under its own client id.
#[tokio::test]
async fn the_owners_clients_act_on_any_non_algo_order_by_the_venues_id() {
    let rig = rig_with(owners_rules()).await;
    rig.positions(&[("BTC", "3")]).await;
    rig.listed().await;

    // Cancelling an order placed on the venue.
    let (status, body) = rig.ask("DELETE", &venue_order(HAND), TELEGRAM, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["of"], "venue");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 1);
    let c = &stored[0];
    assert_eq!(c["command"], "cancel_oid");
    assert_eq!(c["schema"], galata_wire::exec::SCHEMA_OWNER);
    assert_eq!(c["oid"], HAND);
    assert_eq!(c["client"], "telegram");
    assert_eq!(c["login"], OWNER, "the login it acted for is recorded");
    assert_eq!(c["of"], "venue");
    assert_eq!(c["ticker"], "BTC");
    assert!(c.get("cloid").is_none(), "{c}");

    // Amending another client's order: it stays mcp's. (The desk is served on
    // the admitted listener alone, and holds the same grant: `OWNER_CLIENTS`.)
    let (status, body) = rig
        .ask(
            "PATCH",
            &venue_order(MCPS),
            TELEGRAM,
            Some(json!({"price": "100.8"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["of"], "mcp");
    let stored = rig.commands().await;
    assert_eq!(stored.len(), 2);
    let a = &stored[1];
    assert_eq!(a["command"], "amend_oid");
    assert_eq!(a["oid"], MCPS);
    assert_eq!(a["cloid"], mine("o-9"));
    assert_eq!(a["of"], "mcp");
    assert_eq!(a["client"], "telegram");
    assert_eq!(a["price"], "100.8");
    assert_eq!(a["size"], "1", "what is left of it, where no size is named");
    assert_eq!(a["side"], "ask");

    // mcp on a venue order: forbidden, and nothing more stored.
    for (method, body) in [("DELETE", None), ("PATCH", Some(json!({"price": "99.5"})))] {
        let (status, answer) = rig.ask(method, &venue_order(HAND), MCP, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{answer}");
        assert!(
            error(&answer).contains("desk and telegram alone"),
            "{answer}"
        );
    }
    // An algo has none of it either.
    let (status, _) = rig
        .ask("DELETE", &venue_order(HAND), Who::Token(A1), None)
        .await;
    assert!(matches!(
        status,
        StatusCode::FORBIDDEN | StatusCode::UNAUTHORIZED
    ));
    // Nor an order the set does not list.
    let (status, body) = rig
        .ask("DELETE", &venue_order("424242"), TELEGRAM, None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    // Nor an account not named for the client.
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/exec/hyperliquid/acct_s3/venue-orders/9100",
            TELEGRAM,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert_eq!(rig.commands().await.len(), 2);
}

/// `shared-account-orders`, "An algo's order is never an owner action's".
#[tokio::test]
async fn an_algos_order_is_never_an_owner_actions() {
    let rig = rig_with(owners_rules()).await;
    rig.listed().await;
    for (method, body) in [("DELETE", None), ("PATCH", Some(json!({"price": "97"})))] {
        let (status, answer) = rig.ask(method, &venue_order(ALGOS), TELEGRAM, body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{answer}");
        assert!(error(&answer).contains("pausing"), "{answer}");
        assert!(error(&answer).contains("disabl"), "{answer}");
    }
    assert!(rig.commands().await.is_empty());
}

/// `shared-account-orders`, "Owner order actions keep the client checks": an
/// amendment through the band is refused, and while halted a cancel is taken
/// and an amendment is not.
#[tokio::test]
async fn an_owners_amendment_keeps_the_client_checks_and_a_cancel_passes_them_all() {
    let rig = rig_with(owners_rules()).await;
    rig.positions(&[("BTC", "3")]).await;
    rig.listed().await;

    // A sell through the 5% band of the mid at 100.
    let (status, body) = rig
        .ask(
            "PATCH",
            &venue_order(MCPS),
            TELEGRAM,
            Some(json!({"price": "94"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("price_band"), "{body}");
    // Above the order limit: 20 at 100 is 2,000, past 1,000.
    let (status, body) = rig
        .ask(
            "PATCH",
            &venue_order(MCPS),
            TELEGRAM,
            Some(json!({"size": "20"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("order_usd"), "{body}");
    assert!(rig.commands().await.is_empty());

    // Halted: the cancel is taken, the amendment is not.
    rig.reports(Report {
        halted: true,
        ..Report::default()
    });
    let (status, body) = rig
        .ask(
            "PATCH",
            &venue_order(HAND),
            TELEGRAM,
            Some(json!({"price": "99.5"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(error(&body).contains("halted"), "{body}");
    let (status, body) = rig.ask("DELETE", &venue_order(HAND), TELEGRAM, None).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(rig.commands().await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn versioned_twap_requires_its_grant_and_keeps_the_native_schema() {
    let request = json!({"protocol":"1","body":{
        "venue":"hyperliquid","alias":"acct","ticker":"BTC","owner":{"client":"mcp"},
        "intent_id":"scheduled","logical_id":"scheduled","permission":"native_only",
        "value":{"submit":{"side":"bid","size":"2","instruction":{"twap":60},"reduce_only":false}}
    }});
    let path = "/v1/exec/hyperliquid/acct/intents";
    for limit in [None, Some("10000")] {
        let rig = rig_with(shared(twap_table(limit))).await;
        let (code, _) = rig
            .ask(
                "POST",
                path,
                Who::Client("controlboard"),
                Some(request.clone()),
            )
            .await;
        assert_eq!(code, StatusCode::FORBIDDEN);
        let (code, body) = rig.ask("POST", path, MCP, Some(request.clone())).await;
        assert_eq!(body["protocol"], "1");
        let commands = rig.commands().await;
        if limit.is_none() {
            assert!(code.is_client_error(), "{body}");
            assert!(commands.is_empty());
        } else {
            assert_eq!(code, StatusCode::ACCEPTED, "{body}");
            assert_eq!(commands.len(), 1);
            assert_eq!(commands[0]["schema"], 3);
            assert_eq!(commands[0]["command"], "place_twap");
            assert_eq!(commands[0]["minutes"], 60);
            assert_eq!(commands[0]["cloid"], mine("scheduled"));
        }
    }
}
