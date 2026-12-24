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
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_RISK,
    GALATA_RISK_INBOX, Subject, streams,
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
        asset_class: None,
        asset_class_source: None,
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
        quote: None,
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
    /// galata-markets' own state, for what a background task would do.
    markets: Arc<Markets>,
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
        .insert("acct_s2".into());
    // And one on a venue with options, for the greek limits.
    markets
        .exec_accounts
        .entry("derive-xyz".into())
        .or_default()
        .insert("purse_s4".into());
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
    // What each algo did is counted from now, in memory.
    markets.algo_activity =
        galata_markets::algo_activity::Activity::in_memory(galata_markets::now_micros());
    let markets = Arc::new(markets);
    // The Telegram app acts for one admitted login (telegram-client).
    let app = service(
        Tokens::from_source(&Stand)
            .unwrap()
            .with_logins([OWNER.to_string()].into()),
        markets.clone(),
    );
    Rig {
        _broker: broker,
        writer,
        app,
        markets,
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
        // The Telegram app names the login it acts for; a bare token below
        // (`Who::Token`) names none.
        if matches!(who, Who::Client("telegram")) {
            request = request.header("Galata-Acting-For", OWNER);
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

/// The login the Telegram app acts for in these tests.
const OWNER: &str = "owner@example.com";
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

/// `add-controlroom-algos`: an enabled algo is paused and resumed by
/// controlboard and the operator alone; a pause cancels its resting orders
/// that would open or add to a position and leaves those that only reduce
/// it; while paused it may only reduce; a disable clears the pause.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_algo_may_only_reduce_its_position_and_its_adding_orders_are_cancelled() {
    let rig = rig().await;
    rig.account("p1").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    let pause = |name: &'static str, verb: &'static str, who: Who<'static>| {
        let rig = &rig;
        async move {
            rig.ask("POST", &format!("/v1/algos/{name}/{verb}"), who, None)
                .await
        }
    };
    let send = |id: &'static str, extra: Value| {
        let rig = &rig;
        async move {
            rig.ask(
                "POST",
                "/v1/paper/accounts/p1/orders",
                Who::Token(A1),
                Some(order(id, extra)),
            )
            .await
        }
    };
    let sell = |size: &str| json!({"side": "sell", "size": size, "limit_price": "1100"});

    // A disabled algo is not paused.
    let (status, body) = pause("a1", "pause", Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("disabled"),
        "{body}"
    );

    rig.switch("a1", true, Who::Client("controlboard")).await;
    let (_, read) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(read["paused"], false, "{read}");

    // Long 0.05 BTC, from a market buy that fills at the ask.
    let (status, body) = send("a1-r1-1", json!({"type": "market", "limit_price": null})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    rig.until("/v1/paper/accounts/p1/orders/a1-r1-1", |s, b| {
        s == StatusCode::OK && b["status"] == "filled"
    })
    .await;
    rig.until("/v1/strategies/paper/p1/s1", |s, b| {
        s == StatusCode::OK
            && b["instruments"]
                .as_array()
                .is_some_and(|i| i.iter().any(|row| row["ticker"] == "BTC"))
    })
    .await;
    // Resting: a buy, which adds; a sell of the position, which reduces it;
    // a sell through the position, which would open the other side.
    for (id, extra) in [
        ("a1-r1-2", json!({})),
        ("a1-r1-3", sell("0.05")),
        ("a1-r1-4", sell("0.06")),
    ] {
        let (status, body) = send(id, extra).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    rig.until_open("p1", "s1", 3).await;
    let before = rig.positions("p1").await;

    // Only controlboard and the operator pause; an algo cannot.
    let (status, _) = pause("a1", "pause", Who::Token(A1)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = pause("a1", "pause", Who::Client("watcher")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, body) = pause("a1", "pause", Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paused"], true, "{body}");
    assert_eq!(body["changed"], true, "{body}");
    assert_eq!(body["cancelled"], 2, "the buy and the sell through: {body}");
    assert_eq!(body["unacknowledged"], json!([]), "{body}");
    rig.until_open("p1", "s1", 1).await;
    assert_eq!(
        rig.open_under("p1", "s1").await,
        vec!["a1-r1-3".to_string()],
        "the sell that only reduces stays open"
    );
    let after = rig.positions("p1").await;
    let sizes = |rows: &Value| -> Vec<(String, String)> {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|r| (r["ticker"].to_string(), r["size"].to_string()))
            .collect()
    };
    assert_eq!(sizes(&before), sizes(&after), "nothing closed");
    let (_, read) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(read["enabled"], true, "{read}");
    assert_eq!(read["paused"], true, "{read}");

    // Paused again: nothing changes, and it says so.
    let (status, body) = pause("a1", "pause", Who::Client("operator")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["changed"], false, "{body}");

    // While paused: an add is refused, a sell through is refused, a sell of
    // the position is taken, and nothing refused is published.
    let (status, body) = send("a1-r1-5", json!({"size": "0.01"})).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap().contains("paused"), "{body}");
    let (status, body) = send("a1-r1-6", sell("0.06")).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap().contains("paused"), "{body}");
    let (status, body) = send("a1-r1-7", sell("0.05")).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    rig.until_open("p1", "s1", 2).await;
    for refused in ["a1-r1-5", "a1-r1-6"] {
        let (status, _) = rig
            .op(
                "GET",
                &format!("/v1/paper/accounts/p1/orders/{refused}"),
                None,
            )
            .await;
        assert_eq!(
            status,
            StatusCode::NOT_FOUND,
            "{refused} was never published"
        );
    }

    // An amendment is judged by the order it would leave.
    let amend = |body: Value| {
        let rig = &rig;
        async move {
            rig.ask(
                "PATCH",
                "/v1/paper/accounts/p1/orders/a1-r1-3",
                Who::Token(A1),
                Some(body),
            )
            .await
        }
    };
    let (status, body) = amend(json!({"size": "0.06"})).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap().contains("paused"), "{body}");
    let (status, body) = amend(json!({"price": "1090"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // A cancel is always taken.
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/p1/orders/a1-r1-7",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // An algo cannot resume itself; controlboard can, and then it adds again.
    let (status, _) = pause("a1", "resume", Who::Token(A1)).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = pause("a1", "resume", Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paused"], false, "{body}");
    let (status, body) = pause("a1", "resume", Who::Client("controlboard")).await;
    assert_eq!(body["changed"], false, "{status} {body}");
    let (status, body) = send("a1-r1-8", json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // Each pause and resume is kept, with what the pause cancelled.
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    let actions: Vec<(&str, &str)> = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["action"].as_str().unwrap(), c["by"].as_str().unwrap()))
        .collect();
    assert_eq!(
        actions,
        vec![
            ("create", "operator"),
            ("enable", "controlboard"),
            ("pause", "controlboard"),
            ("resume", "controlboard"),
        ],
        "{changes}"
    );
    let kept = &changes["changes"][2];
    assert_eq!(kept["cancelled"], 2, "{kept}");
    assert_eq!(kept["before"]["paused"], false, "{kept}");
    assert_eq!(kept["after"]["paused"], true, "{kept}");

    // A disable clears the pause: enabled again, it is not paused.
    pause("a1", "pause", Who::Client("controlboard")).await;
    rig.switch("a1", false, Who::Client("controlboard")).await;
    let (_, read) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(read["paused"], false, "{read}");
    rig.switch("a1", true, Who::Client("controlboard")).await;
    let (_, read) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(
        (&read["enabled"], &read["paused"]),
        (&json!(true), &json!(false))
    );
}

/// `add-controlroom-algos`, "Pausing while flat" and "Opening while paused
/// and flat": with nothing held, every resting order would open a position.
#[tokio::test(flavor = "multi_thread")]
async fn a_flat_algo_paused_has_every_resting_order_cancelled_and_opens_nothing() {
    let rig = rig().await;
    rig.account("p1").await;
    rig.record("a1", "s1", "p1", A1).await;
    rig.switch("a1", true, Who::Client("controlboard")).await;
    for (id, extra) in [
        ("a1-r1-1", json!({})),
        ("a1-r1-2", json!({"side": "sell", "limit_price": "1100"})),
    ] {
        let (status, body) = rig
            .ask(
                "POST",
                "/v1/paper/accounts/p1/orders",
                Who::Token(A1),
                Some(order(id, extra)),
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    rig.until_open("p1", "s1", 2).await;
    let (status, body) = rig
        .ask("POST", "/v1/algos/a1/pause", Who::Client("operator"), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 2, "{body}");
    rig.until_open("p1", "s1", 0).await;
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/p1/orders",
            Who::Token(A1),
            Some(order(
                "a1-r1-3",
                json!({"side": "sell", "limit_price": "1100"}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(body["error"].as_str().unwrap().contains("paused"), "{body}");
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
            Some(real("s1", "acct_s2", A1, btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{a1}");
    assert_eq!(a1["account"], "hyperliquid/acct_s2");
    assert_eq!(a1["number"], 1);
    let (status, a2) = rig
        .op(
            "PUT",
            "/v1/algos/a2",
            Some(real("s2", "acct_s2", A2, btc.clone(), Value::Null)),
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
            Some(real("s1", "acct_s2", "t3", btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");

    // A real account galata-exec does not trade, and a scope off the venue.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a3",
            Some(real("s3", "acct", "t3", btc.clone(), Value::Null)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("galata-exec does not trade hyperliquid/acct"),
        "{body}"
    );
    let derive = json!([{"venue": "derive-xyz", "ticker": "HYPE-20261225-40-C"}]);
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a3",
            Some(real("s3", "acct_s2", "t3", derive, Value::Null)),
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
                "acct_s2",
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
                "acct_s2",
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
            Some(real("s1", "acct_s2", A1, btc.clone(), limits)),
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
            Some(real("s4", "acct_s2", "t4", btc.clone(), Value::Null)),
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
            "accounts": {"acct_s2": {"window_rebuilt": true, "mismatched": mismatched}},
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        status.join("ledger-hyperliquid.json"),
        serde_json::to_vec(&json!({"accounts": {"acct_s2": {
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
            streams::strategy_subject("hyperliquid", "acct_s2", strategy, kind),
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
                    "strategy": strategy, "venue": "hyperliquid", "alias": "acct_s2",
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
    let path = "/v1/exec/hyperliquid/acct_s2/orders";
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
            "/v1/exec/hyperliquid/acct_s2/halt",
            Who::Client("controlboard"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, body) = rig
        .op("POST", "/v1/exec/hyperliquid/acct_s2/halt", None)
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["halted"], true);
    let (status, body) = rig
        .op("POST", "/v1/exec/hyperliquid/acct_s2/resume", None)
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
            ("hyperliquid.acct_s2", true),
            ("hyperliquid.acct_s2", false)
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

/// `keep-last-status-read`: galata-exec's report and the ledger's, missing for
/// a moment as a report being replaced is to another container, refuse no
/// order: the order is checked against the reports as last read. Reports that
/// stay unreadable refuse as before, a kept copy still states its mismatch,
/// and a cancel is sent in every case.
#[tokio::test(flavor = "multi_thread")]
async fn a_report_missing_for_a_moment_refuses_no_order_and_one_that_stays_missing_does() {
    let rig = rig().await;
    rig.account("p1").await;
    reports(&rig, &[], now_ms());
    let (status, body) = rig
        .op(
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
    let (status, body) = rig.switch("a1", true, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let path = "/v1/exec/hyperliquid/acct_s2/orders";
    let place = |id: &str| {
        let body = real_order(id, "buy", "1", "100", json!({}));
        let rig = &rig;
        async move { rig.ask("POST", path, Who::Token(A1), Some(body)).await }
    };
    let cancel = |id: &str| {
        let at = format!("{path}/{id}");
        let rig = &rig;
        async move { rig.ask("DELETE", &at, Who::Token(A1), None).await }
    };
    let status_dir = rig._dir.path().join("status");
    let gone = || {
        for name in ["exec-hyperliquid.json", "ledger-hyperliquid.json"] {
            let _ = std::fs::remove_file(status_dir.join(name));
        }
    };

    // Read once, as every order reads them.
    let (status, body) = place("a1-r1-1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // Missing for a moment: checked against the reports as last read.
    gone();
    let (status, body) = place("a1-r1-2").await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "not refused as unbuilt: {body}"
    );
    let (status, body) = cancel("a1-r1-1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // A kept copy does not hide a mismatch.
    reports(&rig, &["BTC"], now_ms());
    let (_, body) = place("a1-r1-3").await;
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("BTC is mismatched"),
        "{body}"
    );
    gone();
    let (status, body) = place("a1-r1-4").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("BTC is mismatched"),
        "the kept copy states it: {body}"
    );
    let published = commands(&rig).await.len();

    // Still missing once the copy is too old: refused, as with no report.
    rig.markets.status_files.keep_for(Duration::from_millis(50));
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (status, body) = place("a1-r1-5").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("not rebuilt since galata-exec started"),
        "{body}"
    );
    assert_eq!(commands(&rig).await.len(), published, "nothing published");
    // A cancel is sent whatever the reports read.
    let (status, body) = cancel("a1-r1-2").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

/// `add-controlroom-algos`, on a real account: a pause cancels each adding
/// order by its own cancel and leaves the reducing one; a paused algo's
/// adding order is refused and published nowhere, its reducing one placed.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_algo_on_a_real_account_may_only_reduce_its_position() {
    let rig = rig().await;
    reports(&rig, &[], now_ms());
    let (status, body) = rig
        .op(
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
    rig.switch("a1", true, Who::Client("controlboard")).await;
    // As galata-exec states it: long 2 BTC, with a buy, a sell of 2 and a
    // sell of 3 resting.
    window(
        &rig,
        "s1",
        "positions",
        json!({"as_of_ms": 1, "positions": [
            {"coin": "BTC", "size": "2", "entry_price": "100"}]}),
    )
    .await;
    let resting = |n: u8, side: &str, left: &str| {
        json!({"coin": "BTC", "side": side, "order_id": n.to_string(),
               "cloid": format!("0x676100010000000100000000000000{n:02x}"),
               "remaining": left, "price": "100"})
    };
    window(
        &rig,
        "s1",
        "open_orders",
        json!({"as_of_ms": 1, "orders": [
            resting(1, "bid", "1"), resting(2, "ask", "2"), resting(3, "ask", "3")]}),
    )
    .await;

    let (status, body) = rig
        .ask(
            "POST",
            "/v1/algos/a1/pause",
            Who::Client("controlboard"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 2, "{body}");
    assert_eq!(body["unacknowledged"], json!([]), "{body}");
    let stored = commands(&rig).await;
    let cancels: Vec<&str> = stored
        .iter()
        .filter(|c| c["command"] == "cancel")
        .map(|c| c["cloid"].as_str().unwrap())
        .collect();
    assert_eq!(
        cancels,
        vec![
            "0x67610001000000010000000000000001",
            "0x67610001000000010000000000000003"
        ],
        "the buy and the sell through, each by its own cancel: {stored:?}"
    );
    assert!(
        stored.iter().all(|c| c["command"] != "cancel-strategy"),
        "a pause never cancels the whole strategy"
    );

    let path = "/v1/exec/hyperliquid/acct_s2/orders";
    let before = commands(&rig).await.len();
    for (id, side, size) in [("a1-r1-1", "buy", "1"), ("a1-r1-2", "sell", "3")] {
        let (status, body) = rig
            .ask(
                "POST",
                path,
                Who::Token(A1),
                Some(real_order(id, side, size, "100", json!({}))),
            )
            .await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert!(body["error"].as_str().unwrap().contains("paused"), "{body}");
    }
    assert_eq!(
        commands(&rig).await.len(),
        before,
        "nothing refused is published"
    );
    let (status, body) = rig
        .ask(
            "POST",
            path,
            Who::Token(A1),
            Some(real_order("a1-r1-3", "sell", "2", "100", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

/// `add-algo-var-budget`: an algo whose record states a VaR budget places an
/// order that opens or adds to a position only while its strategy's own VaR,
/// as galata-risk last measured it, is within the budget and fresh; one that
/// reduces is placed whatever its VaR.
#[tokio::test(flavor = "multi_thread")]
async fn over_its_var_budget_or_unmeasured_an_algo_may_only_reduce() {
    let rig = rig().await;
    reports(&rig, &[], now_ms());
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(json!({
                "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s2",
                "token_sha256": digest(A1.as_bytes()),
                "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
                "limits": {"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000",
                           "var_99_usd": "1300"},
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["limits"]["var_99_usd"], "1300", "{body}");
    rig.switch("a1", true, Who::Client("controlboard")).await;
    window(
        &rig,
        "s1",
        "positions",
        json!({"as_of_ms": 1, "positions": [
            {"coin": "BTC", "size": "2", "entry_price": "100"}]}),
    )
    .await;
    window(
        &rig,
        "s1",
        "open_orders",
        json!({"as_of_ms": 1, "orders": []}),
    )
    .await;
    let risk = async_nats::jetstream::new(
        connect_with(
            &rig._broker,
            GALATA_RISK,
            async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_RISK_INBOX),
        )
        .await,
    );
    let measure = |var: f64, age_micros: i64| {
        let at = i64::try_from(now_ms()).unwrap() * 1_000 - age_micros;
        let m = json!({"measured_at": at, "unmeasured": [], "books_unmeasured": [],
            "strategies_unmeasured": [], "books": [{"name": "Algo", "parts": [
                {"account": "hyperliquid/acct_s2", "strategy": "s1", "var_alone_usd": var}]}]});
        let risk = risk.clone();
        async move {
            risk.publish("risk.book.figures", m.to_string().into())
                .await
                .unwrap()
                .await
                .expect("stored");
        }
    };
    let path = "/v1/exec/hyperliquid/acct_s2/orders";
    let send = |id: &'static str, side: &'static str, size: &'static str| {
        rig.ask(
            "POST",
            path,
            Who::Token(A1),
            Some(real_order(id, side, size, "100", json!({}))),
        )
    };

    // Within its budget, an add is placed.
    measure(1_200.0, 60_000_000).await;
    let (status, body) = send("a1-r1-1", "buy", "1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // Over it: an add is refused, a reduction placed.
    measure(1_400.0, 0).await;
    let before = commands(&rig).await.len();
    for (id, side, size) in [("a1-r1-2", "buy", "1"), ("a1-r1-3", "sell", "3")] {
        let (status, body) = send(id, side, size).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        let why = body["error"].as_str().unwrap();
        assert!(why.contains("over its VaR budget"), "{body}");
        assert!(why.contains("$1400") && why.contains("$1300"), "{body}");
    }
    assert_eq!(
        commands(&rig).await.len(),
        before,
        "nothing refused is published"
    );
    let (status, body) = send("a1-r1-4", "sell", "1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // A measurement too old to judge by refuses an add too.
    measure(100.0, 20 * 60 * 1_000_000).await;
    let (status, body) = send("a1-r1-5", "buy", "1").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("cannot be read"),
        "{body}"
    );

    // Raising the budget while enabled is refused; lowering it is not.
    let limits = |var: &str| {
        json!({"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000",
               "var_99_usd": var})
    };
    let (status, body) = rig
        .op("PUT", "/v1/algos/a1/limits", Some(limits("2000")))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = rig
        .op("PUT", "/v1/algos/a1/limits", Some(limits("1000")))
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// `add-controlroom-algos`, `algo-status`: the reads give each algo's status
/// beside its record, to a client granted account data alone.
#[tokio::test(flavor = "multi_thread")]
async fn an_algos_status_is_served_with_its_record_and_judged_fresh_stale_or_never() {
    let rig = rig().await;
    rig.account("p1").await;
    rig.account("p2").await;
    rig.record("a1", "s1", "p1", A1).await;
    rig.record("a2", "s2", "p2", A2).await;
    rig.switch("a1", true, Who::Client("controlboard")).await;
    let now = (now_ms() * 1_000) as i64;
    let status = rig._dir.path().join("status");
    std::fs::write(
        status.join("algo-a1.json"),
        json!({
            "name": "a1", "run": "r1", "enabled": true, "paused": false,
            "phase": "running", "last_market_micros": now,
            "last_order": {"client_order_id": "a1-r1-1", "status": "accepted"},
            "last_failure": null, "counters": {}, "written_at_micros": now,
        })
        .to_string(),
    )
    .unwrap();
    std::fs::write(
        status.join("service-algo-a1.json"),
        json!({"service": "algo-a1", "starts": [{"at_micros": now, "outcome": "started"}]})
            .to_string(),
    )
    .unwrap();

    let (code, body) = rig
        .ask("GET", "/v1/algos", Who::Client("controlboard"), None)
        .await;
    assert_eq!(code, StatusCode::OK, "{body}");
    let of = |name: &str| {
        body["algos"]
            .as_array()
            .unwrap()
            .iter()
            .find(|a| a["name"] == name)
            .unwrap()
            .clone()
    };
    let a1 = of("a1");
    assert_eq!(a1["enabled"], true, "its record: {a1}");
    assert_eq!(a1["status"]["freshness"], "fresh", "{a1}");
    assert_eq!(a1["status"]["follows"], "yes", "{a1}");
    assert_eq!(a1["status"]["phase"], "running", "{a1}");
    assert_eq!(a1["status"]["written_at_micros"], now, "{a1}");
    assert_eq!(a1["status"]["starts"][0]["outcome"], "started", "{a1}");
    let a2 = of("a2");
    assert_eq!(a2["status"]["freshness"], "never", "{a2}");
    assert_eq!(a2["status"]["follows"], "unknown", "{a2}");

    // One algo's read gives the same.
    let (_, one) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(one["status"]["freshness"], "fresh", "{one}");

    // An algo is not granted account data.
    for path in ["/v1/algos", "/v1/algos/a1"] {
        let (code, _) = rig.ask("GET", path, Who::Token(A1), None).await;
        assert_eq!(code, StatusCode::FORBIDDEN, "{path}");
    }

    // A write answers the record alone, and a change keeps no status.
    let (_, switched) = rig.switch("a1", false, Who::Client("controlboard")).await;
    assert!(switched.get("status").is_none(), "{switched}");
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    assert!(!changes.to_string().contains("freshness"), "{changes}");
    // The disable is not yet followed: the report still reads enabled.
    let (_, one) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(one["status"]["follows"], "no", "{one}");
}

/// `add-controlroom-algos`, `algo-activity` and the reset guard: an algo's
/// fills, orders placed and refused and declared counters are counted by
/// period and by epoch; an account is not reset under an enabled algo; a
/// reset starts the epoch's counts again.
#[tokio::test(flavor = "multi_thread")]
async fn an_algos_activity_is_counted_and_its_account_resets_only_while_it_is_disabled() {
    let rig = rig().await;
    rig.account("p1").await;
    rig.account("p2").await;
    rig.record("a1", "s1", "p1", A1).await;
    rig.switch("a1", true, Who::Client("controlboard")).await;
    let send = |id: &'static str, extra: Value| {
        let rig = &rig;
        async move {
            rig.ask(
                "POST",
                "/v1/paper/accounts/p1/orders",
                Who::Token(A1),
                Some(order(id, extra)),
            )
            .await
        }
    };
    let activity = |query: &'static str| {
        let rig = &rig;
        async move {
            let (status, body) = rig
                .ask(
                    "GET",
                    &format!("/v1/algos/a1/activity{query}"),
                    Who::Client("controlboard"),
                    None,
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{body}");
            body
        }
    };

    // A market buy that fills, a limit that rests, and the limit sent again.
    let (status, body) = send("a1-r1-1", json!({"type": "market", "limit_price": null})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    for _ in 0..2 {
        let (status, body) = send("a1-r1-2", json!({})).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    }
    rig.until("/v1/paper/accounts/p1/orders/a1-r1-1", |s, b| {
        s == StatusCode::OK && b["status"] == "filled"
    })
    .await;
    rig.until_open("p1", "s1", 1).await;
    // Paused: an add is refused. A cancel is counted as nothing.
    rig.ask(
        "POST",
        "/v1/algos/a1/pause",
        Who::Client("controlboard"),
        None,
    )
    .await;
    let (status, _) = send("a1-r1-3", json!({})).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    rig.ask(
        "POST",
        "/v1/algos/a1/resume",
        Who::Client("controlboard"),
        None,
    )
    .await;
    let (status, body) = send("a1-r1-4", json!({})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    // (The pause cancelled the first limit: a buy while long adds.)
    rig.until("/v1/paper/accounts/p1/orders/a1-r1-4", |s, b| {
        s == StatusCode::OK && b["status"] == "open"
    })
    .await;
    let (status, _) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/p1/orders/a1-r1-4",
            Who::Token(A1),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    // Its runner reports two stops, then restarts and reports one.
    let status_dir = rig._dir.path().join("status");
    for (run, stops) in [("r1", 2), ("r2", 1)] {
        std::fs::write(
            status_dir.join("algo-a1.json"),
            json!({"name": "a1", "run": run, "enabled": true, "paused": false,
                   "phase": "running", "counters": {"stops": stops},
                   "written_at_micros": galata_markets::now_micros()})
            .to_string(),
        )
        .unwrap();
        // Past the status cache's second, as the background sampler runs.
        tokio::time::sleep(Duration::from_millis(1_100)).await;
        galata_markets::algo_activity::sample_all(&rig.markets);
    }

    rig.until("/v1/algos/a1/activity", |s, b| {
        s == StatusCode::OK && b["periods"]["epoch"]["fills"] == 1
    })
    .await;
    let body = activity("").await;
    assert_eq!(body["epoch"], 1, "{body}");
    assert_eq!(body["account"], "paper/p1", "{body}");
    for label in ["24h", "7d", "30d", "epoch"] {
        let p = &body["periods"][label];
        assert_eq!(p["fills"], 1, "{label}: {body}");
        assert_eq!(
            p["orders_placed"], 3,
            "a repeat is counted once: {label}: {body}"
        );
        assert_eq!(p["orders_refused"], 1, "{label}: {body}");
        assert_eq!(
            p["counters"]["stops"], 3,
            "across the restart: {label}: {body}"
        );
        assert!(p["from_micros"].is_i64(), "{body}");
    }
    // Every value is a count, a period or a time.
    let text = body.to_string();
    for word in ["size", "price", "cash", "pnl", "token"] {
        assert!(!text.contains(word), "{word} in {text}");
    }

    // Only a client granted account data reads it.
    let (status, _) = rig
        .ask("GET", "/v1/algos/a1/activity", Who::Token(A1), None)
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = rig.op("GET", "/v1/algos/a9/activity", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // The account is not reset under the enabled algo, and stays in its epoch.
    let reset = |alias: &'static str| {
        let rig = &rig;
        async move {
            rig.ask(
                "POST",
                &format!("/v1/paper/accounts/{alias}/reset"),
                Who::Client("controlboard"),
                Some(json!({"cash": "100000"})),
            )
            .await
        }
    };
    let (status, body) = reset("p1").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let why = body["error"].as_str().unwrap();
    assert!(
        why.contains("a1") && why.contains("disable it first"),
        "{why}"
    );
    assert_eq!(activity("").await["epoch"], 1, "unchanged");
    // An account no algo names resets as before.
    let (status, body) = reset("p2").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["epoch"], 2, "{body}");

    // Disabled, it resets; the epoch's counts start again, and the earlier
    // epoch's stay readable by its number.
    rig.switch("a1", false, Who::Client("controlboard")).await;
    let (status, body) = reset("p1").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body["epoch"], 2, "{body}");
    rig.until("/v1/algos/a1/activity", |s, b| {
        s == StatusCode::OK && b["epoch"] == 2
    })
    .await;
    let now = activity("").await;
    for label in ["24h", "7d", "30d", "epoch"] {
        let p = &now["periods"][label];
        assert_eq!(p["fills"], 0, "{label}: {now}");
        assert_eq!(p["orders_placed"], 0, "{label}: {now}");
        assert_eq!(p["counters"]["stops"], 0, "{label}: {now}");
    }
    let earlier = activity("?epoch=1").await;
    assert_eq!(earlier["epoch"], 1, "{earlier}");
    let p = &earlier["periods"]["epoch"];
    assert_eq!(p["fills"], 1, "{earlier}");
    assert_eq!(p["orders_placed"], 3, "{earlier}");
    assert_eq!(p["orders_refused"], 1, "{earlier}");
    assert_eq!(p["counters"]["stops"], 3, "{earlier}");
    assert!(earlier["periods"].get("24h").is_none(), "{earlier}");
    let (status, _) = rig.op("GET", "/v1/algos/a1/activity?epoch=7", None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// A runner's report declaring three params (`add-algo-params`): one per
/// class, riskier when higher; one for the algo, riskier when higher; one
/// taken at start, of neither direction.
fn declaring(enabled: bool) -> Value {
    json!({
        "name": "a1", "run": "r1", "enabled": enabled, "paused": false,
        "phase": if enabled { "running" } else { "disabled" },
        "counters": {}, "written_at_micros": galata_markets::now_micros(),
        "params": {
            "declared": [
                {"name": "budget", "kind": "usd", "default": "200", "min": "50", "max": "400",
                 "per": "class", "riskier": "higher"},
                {"name": "stop_levels", "kind": "int", "default": 3, "min": "2", "max": "6",
                 "riskier": "higher"},
                {"name": "widen", "kind": "decimal", "default": "0", "min": "0", "max": "1",
                 "applies": "at_start", "riskier": "neither"}
            ],
            "in_use": {"budget": {"crypto": "200"}, "stop_levels": 3, "widen": "0"}
        }
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algos_params_are_checked_lowered_while_enabled_raised_while_disabled_and_kept() {
    let rig = rig().await;
    rig.account("p1").await;
    let (status, body) = rig
        .record_in(
            "a1",
            "s1",
            "p1",
            A1,
            json!([{"venue": "hyperliquid", "ticker": "BTC", "class": "crypto"}]),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["scope"][0]["class"], "crypto", "{body}");
    let params = |who: Who<'static>, body: Value| {
        let rig = &rig;
        async move { rig.ask("PUT", "/v1/algos/a1/params", who, Some(body)).await }
    };
    let cb = Who::Client("controlboard");

    // Before its runner has reported, nothing can be checked.
    let (status, body) = params(cb, json!({"set": {"stop_levels": 2}})).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("never reported"),
        "{body}"
    );

    // Its runner reports while disabled.
    let report = rig._dir.path().join("status").join("algo-a1.json");
    std::fs::write(&report, declaring(false).to_string()).unwrap();
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    let (_, read) = rig.ask("GET", "/v1/algos/a1", cb, None).await;
    assert_eq!(read["status"]["params"]["reported"], "yes", "{read}");
    assert_eq!(
        read["status"]["params"]["declared"][1]["name"],
        "stop_levels"
    );
    assert_eq!(read["status"]["params"]["in_use"]["stop_levels"], 3);

    // Disabled: any change the declaration takes, riskier ones included.
    let (status, body) = params(
        cb,
        json!({"set": {"budget": {"crypto": "300"}, "widen": "0.2"}}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["params"]["budget"]["crypto"], "300", "{body}");

    // The declaration's checks, each naming the param.
    for (change, word) in [
        (json!({"set": {"stop_levels": 9}}), "stop_levels"),
        (json!({"set": {"stop_levels": "2"}}), "stop_levels"),
        (json!({"set": {"nothing": 1}}), "nothing"),
        (json!({"set": {"budget": {"equities": "100"}}}), "equities"),
        (json!({"set": {"budget": "100"}}), "budget"),
    ] {
        let (status, body) = params(cb, change.clone()).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{change}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains(word),
            "{change}: {body}"
        );
    }

    // Enabling keeps them.
    rig.switch("a1", true, cb).await;
    std::fs::write(&report, declaring(true).to_string()).unwrap();
    let (_, read) = rig.ask("GET", "/v1/algos/a1", cb, None).await;
    assert_eq!(read["params"]["budget"]["crypto"], "300", "{read}");
    assert_eq!(read["params"]["widen"], "0.2", "{read}");

    // Enabled: a move the safer way is taken.
    let (status, body) = params(cb, json!({"set": {"stop_levels": 2}})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = params(cb, json!({"set": {"budget": {"crypto": "250"}}})).await;
    assert_eq!(status, StatusCode::OK, "lowering a class: {body}");
    // A riskier one, or one of neither direction, waits for a disable.
    for change in [
        json!({"set": {"budget": {"crypto": "350"}}}),
        json!({"set": {"stop_levels": 4}}),
        json!({"set": {"widen": "0.1"}}),
        // Clearing crypto would move it from 250 back to the default 200:
        // safer; clearing stop_levels, from 2 back to 3: riskier.
        json!({"clear": [{"name": "stop_levels"}]}),
    ] {
        let (status, body) = params(cb, change.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{change}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains("disable"),
            "{change}: {body}"
        );
    }
    let (status, body) = params(cb, json!({"clear": [{"name": "budget", "key": "crypto"}]})).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "clearing to a lower default: {body}"
    );
    assert!(body["params"].get("budget").is_none(), "{body}");

    // Only controlboard and the operator change params.
    for who in [Who::Client("watcher"), Who::Token(A1)] {
        let (status, body) = params(who, json!({"set": {"stop_levels": 2}})).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    }

    // Each change is kept, with the values before and after.
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    let actions: Vec<(&str, &str)> = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["action"].as_str().unwrap(), c["by"].as_str().unwrap()))
        .collect();
    assert_eq!(
        actions,
        vec![
            ("create", "operator"),
            ("params", "controlboard"),
            ("enable", "controlboard"),
            ("params", "controlboard"),
            ("params", "controlboard"),
            ("params", "controlboard"),
        ],
        "{changes}"
    );
    let lowered = &changes["changes"][3];
    assert_eq!(
        lowered["before"]["params"]["stop_levels"],
        Value::Null,
        "{lowered}"
    );
    assert_eq!(lowered["after"]["params"]["stop_levels"], 2, "{lowered}");
}

/// `add-algo-params`, `algo-limits`: a class's own figures limit its
/// instruments; lowering is taken while enabled and cancels what the new
/// figure refuses, raising waits for a disable.
#[tokio::test(flavor = "multi_thread")]
async fn a_class_figure_limits_its_instruments_lowered_while_enabled_raised_while_disabled() {
    let rig = rig().await;
    reports(&rig, &[], now_ms());
    let defaults = json!({"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"});
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(json!({
                "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s2",
                "token_sha256": digest(A1.as_bytes()),
                "scope": [{"venue": "hyperliquid", "ticker": "BTC", "class": "majors"}],
                "limits": defaults,
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let cb = Who::Client("controlboard");
    rig.switch("a1", true, cb).await;
    // As galata-exec states it: long 45 BTC at 100, a buy of 4 and a sell
    // of 5 resting.
    window(
        &rig,
        "s1",
        "positions",
        json!({"as_of_ms": 1, "positions": [
            {"coin": "BTC", "size": "45", "entry_price": "100"}]}),
    )
    .await;
    let resting = |n: u8, side: &str, left: &str| {
        json!({"coin": "BTC", "side": side, "order_id": n.to_string(),
               "cloid": format!("0x676100010000000100000000000000{n:02x}"),
               "remaining": left, "price": "100"})
    };
    window(
        &rig,
        "s1",
        "open_orders",
        json!({"as_of_ms": 1, "orders": [resting(1, "bid", "4"), resting(2, "ask", "5")]}),
    )
    .await;
    let limits = |who: Who<'static>, body: Value| {
        let rig = &rig;
        async move { rig.ask("PUT", "/v1/algos/a1/limits", who, Some(body)).await }
    };
    let with_majors = |figure: &str| {
        let mut l = defaults.clone();
        l["classes"] = json!({"majors": {"instrument_usd": figure}});
        l
    };

    // Lowering BTC's class to 4,600 while enabled: taken, and the buy that
    // would take BTC to 4,900 is cancelled; the reducing sell is left.
    let before = commands(&rig).await.len();
    let (status, body) = limits(cb, with_majors("4600")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "{body}");
    let stored = commands(&rig).await;
    let cancels: Vec<&str> = stored[before..]
        .iter()
        .filter(|c| c["command"] == "cancel")
        .map(|c| c["cloid"].as_str().unwrap())
        .collect();
    assert_eq!(
        cancels,
        vec!["0x67610001000000010000000000000001"],
        "{stored:?}"
    );

    // Admission takes the class's figure, and names the class.
    let path = "/v1/exec/hyperliquid/acct_s2/orders";
    let (status, body) = rig
        .ask(
            "POST",
            path,
            Who::Token(A1),
            Some(real_order("a1-r1-1", "buy", "2", "100", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let why = body["error"].as_str().unwrap();
    assert!(
        why.contains("instrument_usd") && why.contains("majors"),
        "{body}"
    );
    // Over the new figure, a reducing order is still placed.
    let (status, body) = rig
        .ask(
            "POST",
            path,
            Who::Token(A1),
            Some(real_order("a1-r1-2", "sell", "5", "100", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // A raise, or a class figure removed, waits for a disable.
    let mut gross = with_majors("4600");
    gross["gross_usd"] = json!("9000");
    for change in [with_majors("4800"), defaults.clone(), gross] {
        let (status, body) = limits(cb, change.clone()).await;
        assert_eq!(status, StatusCode::CONFLICT, "{change}: {body}");
        assert!(
            body["error"].as_str().unwrap().contains("disable"),
            "{body}"
        );
    }
    // A class the scope does not state, and a client not granted.
    let mut energy = defaults.clone();
    energy["classes"] = json!({"energy": {"order_usd": "10"}});
    let (status, body) = limits(cb, energy).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body["error"].as_str().unwrap().contains("energy"), "{body}");
    for who in [Who::Client("watcher"), Who::Token(A1)] {
        let (status, _) = limits(who, with_majors("4000")).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }

    // Disabled, the raise is taken.
    rig.switch("a1", false, cb).await;
    let (status, body) = limits(cb, with_majors("4800")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["limits"]["classes"]["majors"]["instrument_usd"],
        "4800"
    );

    // Each change is kept, with the limits before and after.
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    let kept: Vec<&Value> = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["action"] == "limits")
        .collect();
    assert_eq!(kept.len(), 2, "{changes}");
    assert_eq!(kept[0]["by"], "controlboard");
    assert_eq!(kept[0]["cancelled"], 1, "{}", kept[0]);
    assert_eq!(kept[0]["before"]["limits"]["classes"], Value::Null);
    assert_eq!(
        kept[0]["after"]["limits"]["classes"]["majors"]["instrument_usd"],
        "4600"
    );
}

// ---- greek limits on a venue with options (add-derive-algo-execution) ----

const CALL: &str = "BTC-20261225-60000-C";
/// Listed beside `CALL`, expiring 100 days from now: past a 30-day chain.
const FAR: &str = "BTC-20270326-60000-C";

/// As Derive's capture: `CALL` priced at delta 0.25 and vega 20 a contract,
/// and BTC's perpetual and the call each marked against an index of 60,000.
async fn derive_prices(broker: &Broker) {
    let client = connect_with(
        broker,
        "datawatch-derive-xyz",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("derive-xyz")),
    )
    .await;
    // Its listing of BTC's options, which the watchlist checks a scope by.
    let listing = Listing {
        venue: "derive-xyz".into(),
        part: "BTC".into(),
        dex: None,
        read_at_micros: galata_markets::now_micros(),
        refresh_secs: 1_800,
        quote: None,
        // Expiring 10 and 100 days from now, so a 30-day chain admits one
        // whatever the day the test runs: the names' dates are only names.
        instruments: [(CALL, 10), (FAR, 100)]
            .map(|(name, days): (&str, i64)| {
                (name, galata_markets::now_micros() + days * 86_400_000_000)
            })
            .into_iter()
            .map(|(name, expiry_micros)| Listed {
                name: name.into(),
                ticker: name.into(),
                contract: Contract::Option(galata_wire::watchlist::OptionTerms {
                    underlying: "BTC".into(),
                    strike: "60000".into(),
                    expiry_micros,
                    right: galata_wire::watchlist::Right::Call,
                }),
                active: true,
            })
            .collect(),
    };
    // And its perpetuals, under `main`.
    let perpetuals = Listing {
        venue: "derive-xyz".into(),
        part: "main".into(),
        dex: None,
        read_at_micros: galata_markets::now_micros(),
        refresh_secs: 1_800,
        quote: None,
        instruments: vec![perp("BTC-PERP")],
    };
    for (subject, listing) in [
        ("listings.derive-xyz.BTC", &listing),
        ("listings.derive-xyz.main", &perpetuals),
    ] {
        async_nats::jetstream::new(client.clone())
            .publish(subject, serde_json::to_vec(listing).unwrap().into())
            .await
            .unwrap()
            .await
            .unwrap();
    }
    let at = galata_markets::now_micros();
    let on = |ticker: &str, event: Event| {
        Envelope::new(
            Venue::new("derive-xyz").unwrap(),
            Ticker::new(ticker).unwrap(),
            Some(at),
            at,
            event,
        )
    };
    let mark = |m: &str| {
        Event::Mark(galata_wire::Mark {
            mark: Some(n(m)),
            index: Some(n("60000")),
            ..Default::default()
        })
    };
    for e in [
        on(
            CALL,
            Event::OptionPricing(galata_wire::OptionPricing {
                delta: Some(n("0.25")),
                gamma: Some(n("0")),
                vega: Some(n("20")),
                ..Default::default()
            }),
        ),
        on(CALL, mark("2000")),
        on("BTC-PERP", mark("60000")),
    ] {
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

/// galata-exec's and the ledger's reports for the Derive account.
fn derive_reports(rig: &Rig) {
    let status = rig._dir.path().join("status");
    std::fs::write(
        status.join("exec-derive-xyz.json"),
        serde_json::to_vec(&json!({
            "heartbeat_ms": now_ms(),
            "accounts": {"purse_s4": {"window_rebuilt": true, "mismatched": []}},
        }))
        .unwrap(),
    )
    .unwrap();
    std::fs::write(
        status.join("ledger-derive-xyz.json"),
        serde_json::to_vec(&json!({"accounts": {"purse_s4": {
            "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}}))
        .unwrap(),
    )
    .unwrap();
}

/// As galata-exec: one message on the Derive account's strategy window.
async fn derive_window(rig: &Rig, strategy: &str, kind: &str, value: Value) {
    let exec = connect_with(
        &rig._broker,
        galata_broker::GALATA_EXEC,
        async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_EXEC_INBOX),
    )
    .await;
    async_nats::jetstream::new(exec)
        .publish(
            streams::strategy_subject("derive-xyz", "purse_s4", strategy, kind),
            serde_json::to_vec(&value).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn greek_limits_are_needed_to_enable_options_and_lowered_while_enabled() {
    let rig = rig().await;
    derive_prices(&rig._broker).await;
    for _ in 0..100 {
        if rig.markets.listings.of("derive-xyz").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    derive_reports(&rig);
    let cb = Who::Client("controlboard");
    let dollars =
        json!({"order_usd": "1000000", "instrument_usd": "1000000", "gross_usd": "1000000"});
    let with = |delta: &str, gamma: Option<&str>, vega: Option<&str>| {
        let mut l = dollars.clone();
        let mut g = json!({"delta_usd": delta});
        if let Some(gamma) = gamma {
            g["gamma_usd"] = json!(gamma);
        }
        if let Some(vega) = vega {
            g["vega_usd"] = json!(vega);
        }
        l["greeks"] = json!({"BTC": g});
        l
    };
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(json!({
                "strategy": "s1", "venue": "derive-xyz", "alias": "purse_s4",
                "token_sha256": digest(A1.as_bytes()),
                "scope": [{"venue": "derive-xyz", "ticker": CALL},
                          {"venue": "derive-xyz", "ticker": "BTC-PERP"}],
                "limits": with("1000000", Some("100000"), None),
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Enabling without a BTC vega limit is refused, naming both.
    let (status, body) = rig.ask("POST", "/v1/algos/a1/enable", cb, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let why = body["error"].as_str().unwrap();
    assert!(why.contains("BTC") && why.contains("vega_usd"), "{body}");

    // A greek limit on an underlying the scope does not trade is refused.
    let mut eth = with("1000000", Some("100000"), Some("200"));
    eth["greeks"]["ETH"] = json!({"delta_usd": "1", "gamma_usd": "1", "vega_usd": "1"});
    let (status, body) = rig.ask("PUT", "/v1/algos/a1/limits", cb, Some(eth)).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body["error"].as_str().unwrap().contains("ETH"), "{body}");

    // With all three it is enabled.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/algos/a1/limits",
            cb,
            Some(with("1000000", Some("100000"), Some("200"))),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    rig.switch("a1", true, cb).await;

    // Raising a greek figure while enabled waits for a disable.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/algos/a1/limits",
            cb,
            Some(with("1500000", Some("100000"), Some("200"))),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("disable"),
        "{body}"
    );

    // Holding 9 calls, 180 a point of vega, with a buy of 1 resting: 200.
    derive_window(
        &rig,
        "s1",
        "positions",
        json!({"as_of_ms": 1, "positions": [{"coin": CALL, "size": "9", "entry_price": "2000"}]}),
    )
    .await;
    derive_window(
        &rig,
        "s1",
        "open_orders",
        json!({"as_of_ms": 1, "orders": [{"coin": CALL, "side": "bid", "order_id": "1",
               "cloid": "0x67610001000000010000000000000001", "remaining": "1", "price": "2000"}]}),
    )
    .await;

    // Lowering vega to 190 is taken, and the resting buy that would make 200
    // is cancelled.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/algos/a1/limits",
            cb,
            Some(with("1000000", Some("100000"), Some("190"))),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["cancelled"], 1, "{body}");

    // Admission measures an option by its greeks: a buy past 190 is refused,
    // a sell that brings vega down is placed.
    let path = "/v1/exec/derive-xyz/purse_s4/orders";
    let call = |id: &str, side: &str| {
        let mut o = real_order(id, side, "1", "2000", json!({}));
        o["ticker"] = json!(CALL);
        o
    };
    let (status, body) = rig
        .ask("POST", path, Who::Token(A1), Some(call("a1-r1-1", "buy")))
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("BTC vega_usd limit of 190"),
        "{body}"
    );
    let (status, body) = rig
        .ask("POST", path, Who::Token(A1), Some(call("a1-r1-2", "sell")))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    // The perpetual is in scope, and a hedge on it is placed.
    let mut hedge = real_order("a1-r1-3", "sell", "1", "60000", json!({}));
    hedge["ticker"] = json!("BTC-PERP");
    let (status, body) = rig.ask("POST", path, Who::Token(A1), Some(hedge)).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    // The lowering is kept with the figures before and after.
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    let lowered = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|c| c["action"] == "limits")
        .unwrap();
    assert_eq!(
        lowered["before"]["limits"]["greeks"]["BTC"]["vega_usd"],
        "200"
    );
    assert_eq!(
        lowered["after"]["limits"]["greeks"]["BTC"]["vega_usd"],
        "190"
    );
    assert_eq!(lowered["cancelled"], 1, "{lowered}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_chain_admits_its_options_within_its_horizon_and_adds_nothing_to_the_watchlist() {
    let rig = rig().await;
    derive_prices(&rig._broker).await;
    derive_reports(&rig);
    for _ in 0..100 {
        if rig.markets.listings.of("derive-xyz").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let record = |scope: Value| {
        json!({
            "strategy": "s1", "venue": "derive-xyz", "alias": "purse_s4",
            "token_sha256": digest(A1.as_bytes()),
            "scope": scope,
            "limits": {"order_usd": "1000000", "instrument_usd": "1000000",
                       "gross_usd": "1000000",
                       "greeks": {"BTC": {"delta_usd": "1000000", "gamma_usd": "1000000",
                                          "vega_usd": "1000000"}}},
        })
    };
    // A chain on an underlying Derive lists no options on is refused.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(record(
                json!([{"venue": "derive-xyz", "chain": "DOGE", "max_days": 30}]),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body["error"].as_str().unwrap().contains("DOGE"), "{body}");

    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a1",
            Some(record(json!([
                {"venue": "derive-xyz", "chain": "BTC", "max_days": 30},
                {"venue": "derive-xyz", "ticker": "BTC-PERP"},
            ]))),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(body["scope"][0]["chain"], "BTC", "{body}");
    assert_eq!(body["scope"][0]["max_days"], 30, "{body}");

    // The chain added no option to the watchlist; the perpetual is on it.
    let (_, watchlist) = rig.op("GET", "/v1/watchlist", None).await;
    let keys: Vec<&str> = watchlist["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["key"].as_str().unwrap())
        .filter(|k| k.starts_with("derive-xyz"))
        .collect();
    assert_eq!(keys, ["derive-xyz.main.BTC-PERP"], "{watchlist}");

    // Enabled, an option within 30 days is in scope; one in March is not.
    rig.switch("a1", true, Who::Client("controlboard")).await;
    let path = "/v1/exec/derive-xyz/purse_s4/orders";
    let on = |id: &str, ticker: &str| {
        let mut o = real_order(id, "buy", "0.1", "2000", json!({}));
        o["ticker"] = json!(ticker);
        o
    };
    let (status, body) = rig
        .ask("POST", path, Who::Token(A1), Some(on("a1-r1-1", CALL)))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let (status, body) = rig
        .ask("POST", path, Who::Token(A1), Some(on("a1-r1-2", FAR)))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("out_of_scope"),
        "{body}"
    );

    // The algo follows an option its chain admits: on the watchlist, by it.
    let follow = |ticker: &str| json!({"venue": "derive-xyz", "ticker": ticker});
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/algos/a1/follow",
            Who::Token(A1),
            Some(follow(CALL)),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["added"], true, "{body}");
    let (_, watchlist) = rig.op("GET", "/v1/watchlist", None).await;
    let entry = watchlist["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["ticker"] == CALL)
        .cloned()
        .expect("followed");
    assert_eq!(entry["added_by"], "algo:a1", "{entry}");
    // Again: already followed.
    let (_, again) = rig
        .ask(
            "POST",
            "/v1/algos/a1/follow",
            Who::Token(A1),
            Some(follow(CALL)),
        )
        .await;
    assert_eq!(again["added"], false, "{again}");
    // One its chain does not admit, and another client, are refused.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/algos/a1/follow",
            Who::Token(A1),
            Some(follow(FAR)),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/algos/a1/follow",
            Who::Client("controlboard"),
            Some(follow(CALL)),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Its chains: what each admits now, from the listing.
    let (status, chains) = rig
        .ask("GET", "/v1/algos/a1/chains", Who::Token(A1), None)
        .await;
    assert_eq!(status, StatusCode::OK, "{chains}");
    let chain = &chains["chains"][0];
    assert_eq!(chain["underlying"], "BTC", "{chains}");
    let options: Vec<&str> = chain["options"]
        .as_array()
        .unwrap()
        .iter()
        .map(|o| o["ticker"].as_str().unwrap())
        .collect();
    assert_eq!(options, [CALL], "{chains}");
    let (status, _) = rig
        .ask("GET", "/v1/algos/a1/chains", Who::Client("watcher"), None)
        .await;
    assert_eq!(status, StatusCode::OK, "the account grant reads it too");
}

/// `add-mcp-algo-switches`: galata-mcp (`mcp`) stops an algo and never
/// enables one. It pauses and disables on any account, resumes a paper algo,
/// and is refused resuming one on a real account; each change it makes is
/// kept as made by `mcp`.
#[tokio::test(flavor = "multi_thread")]
async fn mcp_stops_an_algo_resumes_only_a_paper_one_and_never_enables() {
    let rig = rig().await;
    reports(&rig, &[], now_ms());
    rig.account("p1").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a2",
            Some(json!({
                "strategy": "s2", "venue": "hyperliquid", "alias": "acct_s2",
                "token_sha256": digest(A2.as_bytes()),
                "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
                "limits": {"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"},
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let mcp = || Who::Client("mcp");
    let verb = |name: &'static str, verb: &'static str| {
        let rig = &rig;
        async move {
            rig.ask("POST", &format!("/v1/algos/{name}/{verb}"), mcp(), None)
                .await
        }
    };

    // It never enables, on paper or on a real account.
    for name in ["a1", "a2"] {
        let (status, body) = rig.switch(name, true, mcp()).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{name}: {body}");
        let (_, read) = rig.op("GET", &format!("/v1/algos/{name}"), None).await;
        assert_eq!(read["enabled"], false, "{read}");
    }

    // A paper algo: paused, resumed and disabled by mcp.
    rig.switch("a1", true, Who::Client("controlboard")).await;
    let (status, body) = verb("a1", "pause").await;
    assert_eq!(
        (status, &body["changed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
    let (status, body) = verb("a1", "resume").await;
    assert_eq!(
        (status, &body["changed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
    let (status, body) = rig.switch("a1", false, mcp()).await;
    assert_eq!(
        (status, &body["changed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
    let (status, body) = rig.switch("a1", false, mcp()).await;
    assert_eq!(
        (status, &body["changed"]),
        (StatusCode::OK, &json!(false)),
        "{body}"
    );
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    let actions: Vec<(&str, &str)> = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["action"].as_str().unwrap(), c["by"].as_str().unwrap()))
        .collect();
    assert_eq!(
        actions,
        vec![
            ("create", "operator"),
            ("enable", "controlboard"),
            ("pause", "mcp"),
            ("resume", "mcp"),
            ("disable", "mcp"),
        ],
        "{changes}"
    );

    // A real-account algo: paused by mcp, but resumed only from the desk.
    let (status, body) = rig.switch("a2", true, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = verb("a2", "pause").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = verb("a2", "resume").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .contains("resumed from the desk"),
        "{body}"
    );
    let (_, read) = rig.op("GET", "/v1/algos/a2", None).await;
    assert_eq!(
        (&read["enabled"], &read["paused"]),
        (&json!(true), &json!(true)),
        "{read}"
    );
    let (status, body) = verb("a2", "resume").await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    // controlboard still resumes it; mcp disables it.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/algos/a2/resume",
            Who::Client("controlboard"),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = rig.switch("a2", false, mcp()).await;
    assert_eq!(
        (status, &body["changed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );

    // Any other client is still refused every switch.
    for client in ["watcher", "risk"] {
        let (status, _) = rig.switch("a2", false, Who::Client(client)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{client}");
    }
}

/// `telegram-client`, "telegram stops algos and never starts them", and
/// "telegram writes are recorded for the login": the Telegram app pauses,
/// resumes a paper algo and disables, for the login it names; it never
/// enables; and a write naming no login is refused before anything changes.
#[tokio::test(flavor = "multi_thread")]
async fn the_telegram_app_stops_an_algo_for_its_login_and_never_starts_one() {
    let rig = rig().await;
    reports(&rig, &[], now_ms());
    rig.account("p1").await;
    assert_eq!(
        rig.record("a1", "s1", "p1", A1).await.0,
        StatusCode::CREATED
    );
    let verb = |verb: &'static str, who: Who<'static>| {
        let rig = &rig;
        async move {
            rig.ask("POST", &format!("/v1/algos/a1/{verb}"), who, None)
                .await
        }
    };
    let telegram = Who::Client("telegram");
    let bare = format!("stand-in-{}", token_var("telegram"));
    let bare: &'static str = Box::leak(bare.into_boxed_str());

    // It never enables.
    let (status, body) = verb("enable", telegram).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    rig.switch("a1", true, Who::Client("controlboard")).await;

    // A write naming no login is refused, and the algo is not paused.
    let (status, body) = verb("pause", Who::Token(bare)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (_, read) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(read["paused"], false, "{read}");

    // It pauses for its login, and resumes a paper algo.
    let (status, body) = verb("pause", telegram).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paused"], true, "{body}");
    let (status, body) = verb("resume", telegram).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["paused"], false, "{body}");
    // And disables.
    let (status, body) = rig.switch("a1", false, telegram).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (_, read) = rig.op("GET", "/v1/algos/a1", None).await;
    assert_eq!(read["enabled"], false, "{read}");

    // A real-account algo: paused by telegram, resumed only from the desk.
    let (status, body) = rig
        .op(
            "PUT",
            "/v1/algos/a2",
            Some(json!({
                "strategy": "s2", "venue": "hyperliquid", "alias": "acct_s2",
                "token_sha256": digest(A2.as_bytes()),
                "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
                "limits": {"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"},
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = rig.switch("a2", true, telegram).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = rig.switch("a2", true, Who::Client("controlboard")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = rig.ask("POST", "/v1/algos/a2/pause", telegram, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = rig.ask("POST", "/v1/algos/a2/resume", telegram, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("real account"),
        "{body}"
    );
    let (_, read) = rig.op("GET", "/v1/algos/a2", None).await;
    assert_eq!(read["paused"], true, "{read}");

    // Each change names telegram and the login; the desk's own names none.
    let (_, changes) = rig.op("GET", "/v1/algos/a1/changes", None).await;
    let kept: Vec<(&str, &str, &str)> = changes["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| {
            (
                c["action"].as_str().unwrap(),
                c["by"].as_str().unwrap(),
                c["login"].as_str().unwrap_or("-"),
            )
        })
        .collect();
    assert_eq!(
        kept,
        [
            ("create", "operator", "-"),
            ("enable", "controlboard", "-"),
            ("pause", "telegram", OWNER),
            ("resume", "telegram", OWNER),
            ("disable", "telegram", OWNER),
        ],
        "{changes}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn recovery_reports_are_bound_to_the_enabled_algo_and_every_child() {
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
                    "strategy": strategy, "venue": "hyperliquid", "alias": "acct_s2",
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

    let path = "/v1/exec/hyperliquid/acct_s2/recovered-controllers";
    let (status, missing) = rig.ask("GET", path, Who::Token(A1), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{missing}");
    let exec = connect_with(
        &rig._broker,
        galata_broker::GALATA_EXEC,
        async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_EXEC_INBOX),
    )
    .await;
    let kv = async_nats::jetstream::new(exec)
        .get_key_value(streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = streams::recovery_report_key("hyperliquid", "acct_s2", 1);
    let report = |number: u16| {
        let client = galata_wire::algo_id::AlgoId {
            number,
            run: 1,
            seq: 2,
        }
        .to_cloid();
        json!({"protocol":"1","body":{"venue":"hyperliquid","alias":"acct_s2","number":1,
        "strategy":"s1","revision":99,"controllers":{"quote":[{
            "venue":"hyperliquid","alias":"acct_s2","ticker":"BTC","owner":{"strategy":"s1"},
            "intent_id":"intent","logical_id":"quote","permission":"allow_managed",
            "value":{"child_id":"child","client_id":client,"venue_id":"42","mode":"managed",
                "state":"open","filled":"0","error":null}
        }]}}})
    };
    kv.put(&key, serde_json::to_vec(&report(1)).unwrap().into())
        .await
        .unwrap();
    let (status, body) = rig.ask("GET", path, Who::Token(A1), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, report(1)["body"]);
    let (status, other) = rig
        .ask(
            "GET",
            &format!("{path}?strategy=s1&number=1"),
            Who::Token(A2),
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{other}");
    assert!(other.get("controllers").is_none());
    assert_eq!(rig.op("GET", path, None).await.0, StatusCode::FORBIDDEN);
    assert!(
        !rig.ask(
            "GET",
            "/v1/exec/hyperliquid/acct_s1/recovered-controllers",
            Who::Token(A1),
            None
        )
        .await
        .0
        .is_success()
    );
    for bad in [report(2), json!({"private":"wrong"})] {
        kv.put(&key, serde_json::to_vec(&bad).unwrap().into())
            .await
            .unwrap();
        let (status, body) = rig.ask("GET", path, Who::Token(A1), None).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert!(body.get("controllers").is_none());
    }
    assert_eq!(
        rig.switch("a1", false, Who::Client("controlboard")).await.0,
        StatusCode::OK
    );
    assert_eq!(
        rig.ask("GET", path, Who::Token(A1), None).await.0,
        StatusCode::FORBIDDEN
    );
}
