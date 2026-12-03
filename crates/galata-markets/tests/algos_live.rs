//! `algo-registry`, the algo half of `paper-orders-api` and `algo-deployment`'s
//! token rule, against a real `nats-server` (the broker's own harness, shared
//! by path), with the real galata-paper executing what galata-markets accepts
//! (`add-algo-runner`, tasks 2.2 to 4.4).
//!
//! ```text
//!   operator --PUT /v1/algos/a1--> galata-markets --> ALGOS, ALGO_CHANGES
//!   algo:a1  --POST order-------> galata-markets --> PAPER_ORDERS --> galata-paper
//! ```
//!
//! Every name is a placeholder (`a1`, `s1`, `p1`); prices and sizes are
//! synthetic. galata-markets is started once per test and never restarted:
//! an algo is added, rotated and removed while it serves.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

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
use galata_paper::core::Config;
use galata_paper::run::{Settings, run};
use galata_wire::watchlist::{Contract, Listed, Listing};
use galata_wire::{Envelope, Event, Instrument, Num, Quote, Ticker, Venue};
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

fn btc(event: Event) -> Envelope {
    let at = galata_markets::now_micros();
    Envelope::new(
        Venue::new("hyperliquid").unwrap(),
        Ticker::new("BTC").unwrap(),
        Some(at),
        at,
        event,
    )
}

fn instrument() -> Event {
    Event::Instrument(Instrument {
        tick_size: n("1"),
        lot_size: n("0.00001"),
        min_size: n("0.00001"),
        contract_type: "perp".into(),
        base: "BTC".into(),
        quote: "USDC".into(),
        hours: "24/7".into(),
        active: true,
        venue_index: None,
        ui_multiplier: None,
        observed_at: 0,
        strike: None,
        expiry_micros: None,
        right: None,
        venue_symbol: None,
        dex: None,
        price_figures: Some(5),
        min_notional: Some(n("10")),
        max_leverage: Some(40),
        isolated_only: None,
    })
}

fn quote() -> Event {
    Event::Quote(Quote {
        bid_px: Some(n("1000")),
        ask_px: Some(n("1001")),
        bid_sz: Some(n("50")),
        ask_sz: Some(n("50")),
        bid_spread: None,
        ask_spread: None,
    })
}

fn perp(ticker: &str) -> Listed {
    Listed {
        name: ticker.into(),
        ticker: ticker.into(),
        contract: Contract::Perpetual,
        active: true,
    }
}

/// Hyperliquid's main listing, as its capture publishes it: BTC, which is
/// quoted, and SOL, which is listed and followed by nobody.
async fn list(broker: &Broker) {
    let client = connect_with(
        broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("hyperliquid")),
    )
    .await;
    let listing = Listing {
        venue: "hyperliquid".into(),
        part: "main".into(),
        dex: None,
        read_at_micros: galata_markets::now_micros(),
        refresh_secs: 300,
        instruments: vec![perp("BTC"), perp("SOL")],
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

async fn capture(broker: &Broker, events: Vec<Event>) {
    let client = connect_with(
        broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("hyperliquid")),
    )
    .await;
    for event in events {
        let e = btc(event);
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

/// Who asks: a static client by name, or an algo by the token it holds.
#[derive(Clone, Copy)]
enum Who<'a> {
    Client(&'a str),
    Token(&'a str),
}

struct Rig {
    _broker: Broker,
    /// Connected as galata-markets, the one writer of the records.
    writer: async_nats::Client,
    app: Router,
    _dir: tempfile::TempDir,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

async fn rig_with(rate: u32) -> Rig {
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    capture(&broker, vec![instrument(), quote()]).await;
    list(&broker).await;

    let dir = tempfile::tempdir().unwrap();
    let settings = Settings {
        broker_url: broker.url(),
        password: support::password("paper"),
        root: dir.path().join("paper"),
        tape: dir.path().join("paper-tape"),
        status: None,
        config: Config::default(),
        checkpoint_micros: 600_000_000,
        projection_every: Duration::from_secs(3600),
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(run(settings, async {
        let _ = stopped.await;
    }));

    let bus = connect_with(
        &broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;
    let mut markets = Markets::over(dir.path().join("tape"));
    markets.algo_orders_per_minute = rate;
    // One real account galata-exec trades, for the records that name one.
    markets
        .exec_accounts
        .entry("hyperliquid".into())
        .or_default()
        .insert("main_s2".into());
    // The status folder galata-exec's and the ledger's reports are read from.
    let status = dir.path().join("status");
    std::fs::create_dir_all(&status).unwrap();
    markets.health.status = status;
    // The state folder (add-state-backup): every record and watchlist change
    // these tests make is kept there too.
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
    let app = service(Tokens::from_source(&Stand).unwrap(), Arc::new(markets));
    Rig {
        _broker: broker,
        writer,
        app,
        _dir: dir,
        stop: Some(stop),
    }
}

async fn rig() -> Rig {
    rig_with(60).await
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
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

    async fn op(&self, method: &str, path: &str, body: Option<Value>) -> (StatusCode, Value) {
        self.ask(method, path, Who::Client("operator"), body).await
    }

    /// Ask until `ok` holds, for up to ten seconds.
    async fn until(&self, path: &str, ok: impl Fn(StatusCode, &Value) -> bool) -> Value {
        for _ in 0..100 {
            let (status, body) = self.op("GET", path, None).await;
            if ok(status, &body) {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (status, body) = self.op("GET", path, None).await;
        panic!("{path} never answered as expected: {status} {body}");
    }

    async fn account(&self, alias: &str) {
        let (status, body) = self
            .op(
                "POST",
                "/v1/paper/accounts",
                Some(json!({"alias": alias, "cash": "100000"})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        self.until("/v1/accounts", |_, b| {
            b["accounts"].as_array().is_some_and(|a| {
                a.iter()
                    .any(|x| x["venue"] == "paper" && x["alias"] == alias)
            })
        })
        .await;
    }

    async fn record(
        &self,
        name: &str,
        strategy: &str,
        alias: &str,
        token: &str,
    ) -> (StatusCode, Value) {
        self.record_in(
            name,
            strategy,
            alias,
            token,
            json!([{"venue": "hyperliquid", "ticker": "BTC"}]),
        )
        .await
    }

    /// A record with this scope.
    async fn record_in(
        &self,
        name: &str,
        strategy: &str,
        alias: &str,
        token: &str,
        scope: Value,
    ) -> (StatusCode, Value) {
        self.op(
            "PUT",
            &format!("/v1/algos/{name}"),
            Some(json!({
                "strategy": strategy,
                "alias": alias,
                "token_sha256": digest(token.as_bytes()),
                "scope": scope,
            })),
        )
        .await
    }

    async fn switch(&self, name: &str, on: bool, who: Who<'_>) -> (StatusCode, Value) {
        let verb = if on { "enable" } else { "disable" };
        self.ask("POST", &format!("/v1/algos/{name}/{verb}"), who, None)
            .await
    }

    /// The account's open orders under a strategy, as its newest set says.
    async fn open_under(&self, alias: &str, strategy: &str) -> Vec<String> {
        let (_, now) = self
            .op("GET", &format!("/v1/accounts/paper/{alias}/now"), None)
            .await;
        now["kinds"]["orders"]["rows"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .iter()
            .filter(|r| r["strategy"] == strategy)
            .filter_map(|r| r["order_id"].as_str().map(str::to_string))
            .collect()
    }

    async fn until_open(&self, alias: &str, strategy: &str, count: usize) {
        for _ in 0..100 {
            if self.open_under(alias, strategy).await.len() == count {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "paper/{alias} never held {count} open {strategy} orders: {:?}",
            self.open_under(alias, strategy).await
        );
    }

    async fn positions(&self, alias: &str) -> Value {
        let (_, now) = self
            .op("GET", &format!("/v1/accounts/paper/{alias}/now"), None)
            .await;
        now["kinds"]["positions"]["rows"].clone()
    }
}

fn order(id: &str, extra: Value) -> Value {
    let mut body = json!({
        "client_order_id": id,
        "venue": "hyperliquid",
        "ticker": "BTC",
        "side": "buy",
        "size": "0.05",
        "type": "limit",
        "limit_price": "900",
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

const A1: &str = "algo-token-a1-0123456789abcdef0123456789abcdef";
const A2: &str = "algo-token-a2-0123456789abcdef0123456789abcdef";

#[tokio::test(flavor = "multi_thread")]
async fn a_record_names_one_strategy_and_one_account_and_starts_disabled() {
    let rig = rig().await;
    rig.account("p1").await;
    rig.account("p2").await;

    // Refusals, each naming what is wrong, and no record kept.
    let (status, body) = rig.record("a.1", "s1", "p1", A1).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("not a token"),
        "{body}"
    );
    let (status, body) = rig.record("a1", "s1", "nope", A1).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("does not exist"),
        "{body}"
    );
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/algos/a1",
            Who::Client("controlboard"),
            Some(json!({"strategy": "s1", "alias": "p1", "token_sha256": digest(A1.as_bytes())})),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "controlboard creates no algo: {body}"
    );

    // Created, disabled, and its answer holds no digest.
    let (status, body) = rig.record("a1", "s1", "p1", A1).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    // Kept in the state folder: one line for the record, without its digest.
    let state = rig._dir.path().join("state");
    let algos = galata_markets::state::read(&state, "ALGOS").unwrap();
    assert_eq!(algos.len(), 1, "{algos:?}");
    assert_eq!(algos[0].key, "a1");
    assert!(
        algos[0]
            .value
            .as_ref()
            .unwrap()
            .get("token_sha256")
            .is_none()
    );

    assert_eq!(body["enabled"], false);
    assert!(!body.to_string().contains(&digest(A1.as_bytes())));
    let (_, one) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(one["strategy"], "s1");
    assert_eq!(one["alias"], "p1");
    assert_eq!(one["enabled"], false);
    assert!(one.get("token_sha256").is_none(), "{one}");

    // A strategy, an account and a digest belong to one algo.
    let (status, body) = rig.record("a2", "s1", "p2", A2).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("a1"),
        "names the holder: {body}"
    );
    let (status, body) = rig.record("a2", "s2", "p1", A2).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().contains("a1"), "{body}");
    let (status, body) = rig.record("a2", "s2", "p2", A1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (_, listed) = rig.op("GET", "/v1/algos", None).await;
    assert_eq!(listed["algos"].as_array().unwrap().len(), 1, "{listed}");

    // Its token is accepted at once, as an algo that is disabled.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-1", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("disabled"),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_enabled_algo_trades_its_own_account_and_strategy_alone() {
    let rig = rig().await;
    rig.account("p1").await;
    rig.account("p2").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );

    // Only controlboard and the operator switch an algo; the algo cannot.
    let (status, _) = rig.switch("a1", true, Who::Token(A1)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = rig.switch("a1", true, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["changed"], true);
    let (_, again) = rig.switch("a1", true, Who::Client("operator")).await;
    assert_eq!(again["changed"], false, "a repeat changes nothing: {again}");

    // An enabled algo's record cannot be changed.
    let (status, body) = rig.record("a1", "s1", "p2", A1).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("disabled first"),
        "{body}"
    );

    // Another account and another strategy are refused, and nothing placed.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p2/orders",
            Who::Token(A1),
            Some(order("a1-r1-1", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-2", json!({"strategy": "manual"}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("manual"),
        "names it: {body}"
    );

    // An omitted strategy is the algo's own.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-3", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["strategy"], "s1");

    // A hand-placed order on its account is not the algo's to touch or cancel.
    let (status, _) = rig
        .op(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Some(order("m-1", json!({"strategy": "manual"}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    rig.until_open("p1", "manual", 1).await;
    rig.until_open("p1", "s1", 1).await;
    for (method, body) in [
        ("DELETE", None),
        ("PATCH", Some(json!({"price": "901"}))),
        ("GET", None),
    ] {
        let (status, answer) = rig
            .ask(
                method,
                "/v1/paper/accounts/p1/orders/m-1",
                Who::Token(A1),
                body,
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method}: {answer}");
    }
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["cancelled"], 1);
    rig.until_open("p1", "s1", 0).await;
    assert_eq!(
        rig.open_under("p1", "manual").await,
        vec!["m-1".to_string()],
        "the manual order stays open"
    );

    // An algo creates and resets no account, and reads nothing else.
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/paper/accounts",
            Who::Token(A1),
            Some(json!({"alias": "p9", "cash": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/reset",
            Who::Token(A1),
            Some(json!({"cash": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    for path in [
        "/v1/accounts",
        "/v1/accounts/paper/p1/now",
        "/v1/algos",
        "/v1/strategies/paper/p1",
    ] {
        let (status, answer) = rig.ask("GET", path, Who::Token(A1), None).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{path}: {answer}");
    }
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/paper/p1/orders/m-1",
            Who::Token(A1),
            Some(json!({"strategy": "s1"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "no strategy writes");
    let (status, _) = rig.ask("GET", "/v1/risk", Who::Token(A1), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "no risk data");
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/watchlist",
            Who::Token(A1),
            Some(json!({"venue": "hyperliquid", "ticker": "ETH"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "no watchlist writes");
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/algos/a1",
            Who::Token(A1),
            Some(json!({"strategy": "s9", "alias": "p1", "token_sha256": digest(b"x")})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "no registry writes");
}

#[tokio::test(flavor = "multi_thread")]
async fn disabling_cancels_the_algos_resting_orders_keeps_its_position_and_is_kept() {
    let rig = rig().await;
    rig.account("p1").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        rig.switch("a1", true, Who::Client("controlboard")).await.0,
        StatusCode::OK
    );

    // A position, from a market buy that fills at the ask.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order(
                "a1-r1-1",
                json!({"type": "market", "limit_price": null}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    rig.until("/v1/paper/accounts/p1/orders/a1-r1-1", |s, b| {
        s == StatusCode::OK && b["status"] == "filled"
    })
    .await;
    // Two resting limits of its own, and one hand-placed.
    for id in ["a1-r1-2", "a1-r1-3"] {
        let (status, body) = rig
            .ask(
                "POST",
                "/v1/paper/accounts/p1/orders",
                Who::Token(A1),
                Some(order(id, json!({}))),
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    rig.op(
        "POST",
        "/v1/paper/accounts/p1/orders",
        Some(order("m-1", json!({"strategy": "manual"}))),
    )
    .await;
    rig.until_open("p1", "s1", 2).await;
    rig.until_open("p1", "manual", 1).await;
    let before = rig.positions("p1").await;
    assert!(before.as_array().is_some_and(|p| !p.is_empty()), "{before}");

    let (status, body) = rig.switch("a1", false, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 2, "{body}");
    assert_eq!(body["enabled"], false);

    rig.until_open("p1", "s1", 0).await;
    assert_eq!(
        rig.open_under("p1", "manual").await,
        vec!["m-1".to_string()]
    );
    let after = rig.positions("p1").await;
    assert_eq!(
        before.as_array().unwrap().len(),
        after.as_array().unwrap().len(),
        "no position closed: {before} then {after}"
    );
    for (b, a) in before
        .as_array()
        .unwrap()
        .iter()
        .zip(after.as_array().unwrap())
    {
        assert_eq!(b["size"], a["size"], "the position is unchanged");
    }

    // An order a moment later is refused as disabled, and nothing published.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-4", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap().contains("disabled"));
    let (status, _) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/p1/orders/a1-r1-2",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "a disabled algo cancels nothing either"
    );

    // The record read straight after says disabled.
    let (_, one) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(one["enabled"], false);

    // Deleted while disabled: its token is refused from then on, with no
    // restart, and every change stays readable.
    let (status, body) = rig.op("DELETE", "/v1/algos/a1", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-5", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    assert_eq!(status, StatusCode::OK, "{changes}");
    let changes = changes["changes"].as_array().unwrap();
    let actions: Vec<&str> = changes
        .iter()
        .map(|c| c["action"].as_str().unwrap())
        .collect();
    assert_eq!(actions, vec!["create", "enable", "disable", "delete"]);
    assert_eq!(changes[0]["by"], "operator");
    assert_eq!(changes[1]["by"], "controlboard");
    assert_eq!(changes[2]["cancelled"], 2);
    assert!(changes.iter().all(|c| c["at"].as_i64().is_some()));
    let shown = serde_json::to_string(changes).unwrap();
    assert!(
        !shown.contains(&digest(A1.as_bytes())),
        "no change carries the digest"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_is_rotated_while_galata_markets_serves() {
    let rig = rig().await;
    rig.account("p1").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    // Rotated while disabled: the old token is refused, the new one is a1.
    let (status, body) = rig.record("a1", "s1", "p1", A2).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _) = rig
        .ask(
            "GET",
            "/v1/paper/accounts/p1/orders/x-1",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "the old token");
    let (status, body) = rig
        .ask(
            "GET",
            "/v1/paper/accounts/p1/orders/x-1",
            Who::Token(A2),
            None,
        )
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "the new token is a1, disabled: {body}"
    );
    assert!(body["error"].as_str().unwrap().contains("a1"), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algos_order_rate_is_limited_and_its_cancels_are_not() {
    let rig = rig_with(2).await;
    rig.account("p1").await;
    rig.account("p2").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        rig.record("a2", "s2", "p2", A2).await.0,
        StatusCode::CREATED
    );
    rig.switch("a1", true, Who::Client("operator")).await;
    rig.switch("a2", true, Who::Client("operator")).await;

    for id in ["a1-r1-1", "a1-r1-2"] {
        let (status, body) = rig
            .ask(
                "POST",
                "/v1/paper/accounts/p1/orders",
                Who::Token(A1),
                Some(order(id, json!({}))),
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-3", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "{body}");
    assert!(
        body["error"].as_str().unwrap().starts_with("rate_limited"),
        "{body}"
    );

    // Cancelling while limited is accepted.
    rig.until_open("p1", "s1", 2).await;
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/p1/orders/a1-r1-1",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // Another algo is not slowed.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p2/orders",
            Who::Token(A2),
            Some(order("a2-r1-1", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scope_is_kept_and_its_instruments_followed_and_an_unlisted_one_refused() {
    let rig = rig().await;
    rig.account("p1").await;
    rig.account("p2").await;

    // SOL is listed and followed by nobody: the scope adds it.
    let (status, body) = rig
        .record_in(
            "a1",
            "s1",
            "p1",
            A1,
            json!([{"venue": "hyperliquid", "ticker": "SOL"}]),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["scope"],
        json!([{"venue": "hyperliquid", "ticker": "SOL"}])
    );
    rig.until("/v1/watchlist", |_, b| b.to_string().contains("\"SOL\""))
        .await;
    // The add is kept in the state folder too: one line, SOL's.
    let watched = galata_markets::state::read(&rig._dir.path().join("state"), "WATCHLIST").unwrap();
    assert_eq!(watched.len(), 1, "{watched:?}");
    assert!(watched[0].key.ends_with("SOL"), "{watched:?}");

    // An instrument the venue does not list refuses the change, and no
    // record is kept.
    let (status, body) = rig
        .record_in(
            "a2",
            "s2",
            "p2",
            A2,
            json!([{"venue": "hyperliquid", "ticker": "NOPE"}]),
        )
        .await;
    assert!(status.is_client_error(), "{status} {body}");
    assert!(body["error"].as_str().unwrap().contains("NOPE"), "{body}");
    assert_eq!(
        rig.op("GET", "/v1/algos/a2", None).await.0,
        StatusCode::NOT_FOUND
    );

    // A venue that takes no paper orders is refused, naming the entry.
    let (status, body) = rig
        .record_in(
            "a2",
            "s2",
            "p2",
            A2,
            json!([{"venue": "nowhere", "ticker": "HYPE"}]),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("nowhere:HYPE"),
        "{body}"
    );

    // No scope is an empty one.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a2",
            Some(json!({"strategy": "s2", "alias": "p2", "token_sha256": digest(A2.as_bytes())})),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["scope"], json!([]));

    // A change of scope is kept with what it was and what it became.
    let (status, _) = rig.record("a1", "s1", "p1", A1).await;
    assert_eq!(status, StatusCode::OK);
    let changes = rig
        .until("/v1/algos/a1/changes", |_, b| {
            b["changes"].as_array().is_some_and(|c| c.len() == 2)
        })
        .await;
    let change = &changes["changes"][1];
    assert_eq!(change["before"]["scope"][0]["ticker"], "SOL", "{change}");
    assert_eq!(change["after"]["scope"][0]["ticker"], "BTC", "{change}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_outside_the_scope_is_refused_uncounted_and_a_resting_one_still_cancels() {
    // One placement a minute: a refused one must not spend it.
    let rig = rig_with(1).await;
    rig.account("p1").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    assert_eq!(
        rig.switch("a1", true, Who::Client("operator")).await.0,
        StatusCode::OK
    );

    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-1", json!({"ticker": "ETH"}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains("out_of_scope") && error.contains("hyperliquid:ETH"),
        "{body}"
    );

    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order("a1-r1-2", json!({}))),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "the refusal spent no rate: {body}"
    );
    rig.until_open("p1", "s1", 1).await;
    assert!(
        rig.open_under("p1", "s1")
            .await
            .contains(&"a1-r1-2".to_string())
    );

    // In scope, an amendment passes the scope check: it reaches the rate,
    // which this rig's one-a-minute has spent.
    let (status, body) = rig
        .ask(
            "PATCH",
            "/v1/paper/accounts/p1/orders/a1-r1-2",
            Who::Token(A1),
            Some(json!({"price": "899"})),
        )
        .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS, "in scope: {body}");
    assert!(!body.to_string().contains("out_of_scope"), "{body}");

    // Its scope narrowed under it to BTC on another venue, as no route
    // allows while enabled: the resting Hyperliquid BTC order may no longer
    // be amended, though its ticker is in scope, and may still be cancelled.
    let kv = async_nats::jetstream::new(rig.writer.clone())
        .get_key_value("ALGOS")
        .await
        .unwrap();
    let record = json!({
        "strategy": "s1", "alias": "p1", "token_sha256": digest(A1.as_bytes()),
        "scope": [{"venue": "rh-crypto", "ticker": "BTC"}],
        "enabled": true, "changed_by": "operator", "changed_at": 1,
    });
    kv.put("a1", serde_json::to_vec(&record).unwrap().into())
        .await
        .unwrap();
    rig.until("/v1/algos/a1", |_, b| b["scope"][0]["venue"] == "rh-crypto")
        .await;
    let (_, state) = rig
        .op("GET", "/v1/paper/accounts/p1/orders/a1-r1-2", None)
        .await;
    assert_eq!(state["instrument_venue"], "hyperliquid", "{state}");
    assert_eq!(state["ticker"], "BTC", "{state}");

    let (status, body) = rig
        .ask(
            "PATCH",
            "/v1/paper/accounts/p1/orders/a1-r1-2",
            Who::Token(A1),
            Some(json!({"price": "901"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let error = body["error"].as_str().unwrap();
    assert!(
        error.contains("out_of_scope") && error.contains("hyperliquid:BTC"),
        "judged by its venue, not its ticker alone: {body}"
    );
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/p1/orders/a1-r1-2",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    rig.until_open("p1", "s1", 0).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_watcher_reads_paper_accounts_and_writes_none() {
    // `add-algo-trade-alerts`: the watcher follows an algo's paper account.
    let rig = rig().await;
    rig.account("p1").await;
    let (status, listed) = rig
        .ask("GET", "/v1/accounts", Who::Client("watcher"), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let p1 = listed["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["venue"] == "paper" && a["alias"] == "p1")
        .cloned();
    assert!(p1.is_some(), "listed to the watcher: {listed}");
    let (status, body) = rig
        .ask(
            "GET",
            "/v1/accounts/paper/p1/now",
            Who::Client("watcher"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Client("watcher"),
            Some(order("w-1", json!({}))),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "a paper read is no paper write: {body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn algos_share_a_real_account_with_numbers_never_reused_and_limits_to_enable() {
    let rig = rig().await;
    let real = |strategy: &str, alias: &str, token: &str, scope: Value, limits: Value| {
        json!({
            "strategy": strategy,
            "venue": "hyperliquid",
            "alias": alias,
            "token_sha256": digest(token.as_bytes()),
            "scope": scope,
            "limits": limits,
        })
    };
    let btc = json!([{"venue": "hyperliquid", "ticker": "BTC"}]);

    // Two algos on one real account, each numbered.
    let (status, a1) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(real("s1", "main_s2", A1, btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{a1}");
    assert_eq!(a1["account"], "hyperliquid/main_s2");
    assert_eq!(a1["number"], 1);
    let (status, a2) = rig
        .op(
            "PUT",
            "/v1/algos/a2",
            Some(real("s2", "main_s2", A2, btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "a real account is shared: {a2}"
    );
    assert_eq!(a2["number"], 2);

    // A strategy is still one algo's.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a3",
            Some(real("s1", "main_s2", "t3", btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    // A real account galata-exec does not trade, and a scope off the venue.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a3",
            Some(real("s3", "main", "t3", btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("galata-exec does not trade hyperliquid/main"),
        "{body}"
    );
    let derive = json!([{"venue": "derive-xyz", "ticker": "HYPE-20261225-40-C"}]);
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a3",
            Some(real("s3", "main_s2", "t3", derive, Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("derive-xyz:HYPE-20261225-40-C"),
        "{body}"
    );

    // A limit that is not a positive decimal string.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(real(
                "s1",
                "main_s2",
                A1,
                btc.clone(),
                json!({"order_usd": "-5"}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // Enabling on a real account needs all three limits.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(real(
                "s1",
                "main_s2",
                A1,
                btc.clone(),
                json!({"order_usd": "100", "gross_usd": "1000"}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["number"], 1, "a change keeps the number");
    let (status, body) = rig.switch("a1", true, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("instrument_usd"),
        "{body}"
    );
    let (_, one) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(one["enabled"], false);
    let limits = json!({"order_usd": "100", "instrument_usd": "500", "gross_usd": "1000"});
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(real("s1", "main_s2", A1, btc.clone(), limits)),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = rig.switch("a1", true, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["enabled"], true);

    // A deleted algo's number is never given again.
    let (status, body) = rig.op("DELETE", "/v1/algos/a2", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, a4) = rig
        .op(
            "PUT",
            "/v1/algos/a4",
            Some(real("s4", "main_s2", "t4", btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{a4}");
    assert_eq!(a4["number"], 3, "2 was a2's: {a4}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_record_from_before_accounts_named_a_venue_reads_as_paper() {
    let rig = rig().await;
    let old = json!({
        "strategy": "s9", "alias": "p9", "token_sha256": digest(b"t9"),
        "enabled": false, "changed_by": "operator", "changed_at": 0,
    });
    async_nats::jetstream::new(rig.writer.clone())
        .get_key_value("ALGOS")
        .await
        .unwrap()
        .put("a9", serde_json::to_vec(&old).unwrap().into())
        .await
        .unwrap();
    let one = rig
        .until("/v1/algos/a9", |status, _| status == StatusCode::OK)
        .await;
    assert_eq!(one["account"], "paper/p9", "{one}");
    assert_eq!(one["alias"], "p9", "the alias is still answered");
    assert_eq!(one["number"], Value::Null);
}

// ---- add-hyperliquid-algo-execution: real orders --------------------------------------

/// galata-exec's report and the ledger's, as their services write them.
fn reports(rig: &Rig, mismatched: &[&str], heartbeat_ms: u64) {
    let status = rig._dir.path().join("status");
    std::fs::write(
        status.join("exec-hyperliquid.json"),
        serde_json::to_vec(&json!({
            "heartbeat_ms": heartbeat_ms,
            "accounts": {"main_s2": {"window_rebuilt": true, "mismatched": mismatched}},
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        status.join("ledger-hyperliquid.json"),
        serde_json::to_vec(&json!({"accounts": {"main_s2": {
            "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}}))
        .unwrap(),
    )
    .unwrap();
}

fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

/// As galata-exec: publish one strategy's window message.
async fn window(rig: &Rig, strategy: &str, kind: &str, value: Value) {
    let exec = connect_with(
        &rig._broker,
        galata_broker::GALATA_EXEC,
        async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_EXEC_INBOX),
    )
    .await;
    async_nats::jetstream::new(exec)
        .publish(
            streams::strategy_subject("hyperliquid", "main_s2", strategy, kind),
            serde_json::to_vec(&value).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
}

/// As galata-exec: every command stored on the account's order stream.
async fn commands(rig: &Rig) -> Vec<Value> {
    use futures_util::StreamExt;
    let exec = connect_with(
        &rig._broker,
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
        out.push(serde_json::from_slice(&m.payload).unwrap());
    }
    out
}

fn real_order(id: &str, side: &str, size: &str, price: &str, extra: Value) -> Value {
    let mut body = json!({
        "client_order_id": id, "ticker": "BTC", "side": side,
        "size": size, "price": price,
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

#[tokio::test(flavor = "multi_thread")]
async fn real_orders_come_from_their_algo_alone_and_pass_the_checks() {
    let rig = rig().await;
    rig.account("p1").await;
    reports(&rig, &[], now_ms());
    let limits = json!({"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"});
    for (name, strategy, token) in [("a1", "s1", A1), ("a2", "s2", A2)] {
        let (status, body) = rig
            .op(
                "PUT",
                &format!("/v1/algos/{name}"),
                Some(json!({
                    "strategy": strategy, "venue": "hyperliquid", "alias": "main_s2",
                    "token_sha256": digest(token.as_bytes()),
                    "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
                    "limits": limits,
                })),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let (status, body) = rig.switch(name, true, Who::Client("controlboard")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let path = "/v1/exec/hyperliquid/main_s2/orders";
    let run = "r1";

    // Nobody else places a real order.
    let (status, _) = rig
        .ask(
            "POST",
            path,
            Who::Client("controlboard"),
            Some(real_order("x-r1-1", "buy", "1", "100", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // a1's own, passing every check: published with its derived client id.
    let (status, body) = rig
        .ask(
            "POST",
            path,
            Who::Token(A1),
            Some(real_order(
                &format!("a1-{run}-1"),
                "buy",
                "1",
                "100",
                json!({}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let cloid = body["cloid"].as_str().unwrap().to_string();
    assert!(cloid.starts_with("0x67610001"), "a1 is number 1: {cloid}");
    let stored = commands(&rig).await;
    assert_eq!(stored.len(), 1);
    assert_eq!(stored[0]["command"], "place");
    assert_eq!(stored[0]["strategy"], "s1");
    assert_eq!(stored[0]["cloid"], cloid);

    // Each check refuses, naming itself, and publishes nothing.
    let refused = |id: &str, side: &str, size: &str, price: &str, extra: Value| {
        let body = real_order(id, side, size, price, extra);
        let rig = &rig;
        async move { rig.ask("POST", path, Who::Token(A1), Some(body)).await }
    };
    let (status, body) = refused("a1-r1-2", "buy", "11", "100", json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("order_usd"),
        "{body}"
    );
    let (status, body) = refused("a1-r1-3", "sell", "1", "100", json!({"reduce_only": true})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("reduce-only"),
        "{body}"
    );
    window(
        &rig,
        "s2",
        "open_orders",
        json!({"as_of_ms": 1, "orders": [{
        "coin": "BTC", "side": "ask", "cloid": "0x6761000200000001000000000000000a",
        "order_id": "9", "remaining": "1", "price": "100"}]}),
    )
    .await;
    let (status, body) = refused("a1-r1-4", "buy", "1", "101", json!({})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("cross s2's"),
        "{body}"
    );
    let (status, _) = refused(
        "a1-r1-5",
        "buy",
        "1",
        "101",
        json!({"time_in_force": "alo"}),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "post-only crosses nothing");

    // Cancelled at once, before any window states it: sent as it was routed
    // (2026-12-03: refused, and the order left resting). One never placed is
    // still refused.
    let (status, body) = rig
        .ask("DELETE", &format!("{path}/a1-r1-5"), Who::Token(A1), None)
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let cancel = commands(&rig)
        .await
        .into_iter()
        .rev()
        .find(|c| c["command"] == "cancel");
    assert_eq!(
        cancel.as_ref().map(|c| c["ticker"].clone()),
        Some(json!("BTC")),
        "{cancel:?}"
    );
    let (status, body) = rig
        .ask("DELETE", &format!("{path}/a1-r1-99"), Who::Token(A1), None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");

    // A mismatched coin stops new orders, never a cancel.
    reports(&rig, &["BTC"], now_ms());
    let (status, body) = refused("a1-r1-6", "buy", "1", "99", json!({})).await;
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("BTC is mismatched"),
        "{status} {body}"
    );
    window(
        &rig,
        "s1",
        "open_orders",
        json!({"as_of_ms": 2, "orders": [{
        "coin": "BTC", "side": "bid", "cloid": cloid, "order_id": "8",
        "remaining": "1", "price": "100"}]}),
    )
    .await;
    let (status, body) = rig
        .ask(
            "DELETE",
            &format!("{path}/a1-{run}-1"),
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "a cancel passes: {body}");

    // A stopped galata-exec stops new orders.
    reports(&rig, &[], now_ms() - 120_000);
    let (_, body) = refused("a1-r1-7", "buy", "1", "99", json!({})).await;
    assert!(
        body["error"].as_str().unwrap().contains("not running"),
        "{body}"
    );

    // a2 shares the account and places as its own strategy, never as s1.
    reports(&rig, &[], now_ms());
    let (status, body) = rig
        .ask(
            "POST",
            path,
            Who::Token(A2),
            Some(real_order(
                "a2-r1-1",
                "sell",
                "1",
                "120",
                json!({"strategy": "s1"}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    // Halts are the operator's.
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/exec/hyperliquid/main_s2/halt",
            Who::Client("controlboard"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = rig
        .op("POST", "/v1/exec/hyperliquid/main_s2/halt", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["halted"], true);
    let (status, body) = rig
        .op("POST", "/v1/exec/hyperliquid/main_s2/resume", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Each kept in the state folder before the bucket was written
    // (add-state-backup), so a broker rebuilt from it keeps the halt.
    let kept = galata_markets::state::read(&rig._dir.path().join("state"), "EXEC").unwrap();
    let halts: Vec<(&str, bool)> = kept
        .iter()
        .map(|l| {
            let v = l.value.as_ref().expect("a halt or a resume");
            (l.key.as_str(), v["halted"].as_bool().unwrap())
        })
        .collect();
    assert_eq!(
        halts,
        vec![
            ("hyperliquid.main_s2", true),
            ("hyperliquid.main_s2", false)
        ]
    );

    // Disabling a1 cancels its strategy's orders through galata-exec.
    let before = commands(&rig).await.len();
    let (status, body) = rig.switch("a1", false, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "one open in the window: {body}");
    let after = commands(&rig).await;
    assert_eq!(after.len(), before + 1);
    assert_eq!(after.last().unwrap()["command"], "cancel_strategy");
    assert_eq!(after.last().unwrap()["strategy"], "s1");
}
