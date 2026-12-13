//! `paper-orders-api` and the paper half of `account-data-access`, against a
//! real `nats-server` (the broker's own harness, shared by path), with the
//! real galata-paper executing what galata-markets accepts
//! (`add-paper-trading`, tasks 4.1 to 4.6).
//!
//! ```text
//!   operator --POST--> galata-markets --> PAPER_ORDERS --> galata-paper
//!                                                              |
//!   operator <--GET--- galata-markets <-- ACCOUNTS <-----------+
//! ```
//!
//! Prices and sizes are synthetic.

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
use galata_markets::{Markets, app, routes};
use galata_paper::core::Config;
use galata_paper::run::{Settings, run};
use galata_wire::{Envelope, Event, Instrument, Num, Quote, Ticker, Venue};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use support::{Broker, connect, connect_with};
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

fn now() -> i64 {
    galata_markets::now_micros()
}

fn btc(event: Event) -> Envelope {
    let at = now();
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

/// The capture, publishing the market.
async fn capture(broker: &Broker, events: Vec<Event>) {
    let client = connect(broker, "datawatch-hyperliquid").await;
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

struct Rig {
    _broker: Broker,
    app: Router,
    _dir: tempfile::TempDir,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

async fn rig() -> Rig {
    rig_reading_paper(&galata_markets::access::PAPER_READ_CLIENTS).await
}

/// The rig, with paper reads granted to `paper_clients` alone.
async fn rig_reading_paper(paper_clients: &'static [&'static str]) -> Rig {
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    capture(&broker, vec![instrument(), quote()]).await;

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
    markets.bus = Some(bus);
    markets.paper_clients = paper_clients;
    let app = app(
        Tokens::from_source(&Stand).unwrap(),
        routes(Arc::new(markets)),
    );
    Rig {
        _broker: broker,
        app,
        _dir: dir,
        stop: Some(stop),
    }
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
        client: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder().method(method).uri(path).header(
            "Authorization",
            format!("Bearer stand-in-{}", token_var(client)),
        );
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

    /// Ask until `ok` holds, for up to ten seconds.
    async fn until(
        &self,
        path: &str,
        client: &str,
        ok: impl Fn(StatusCode, &Value) -> bool,
    ) -> Value {
        for _ in 0..100 {
            let (status, body) = self.ask("GET", path, client, None).await;
            if ok(status, &body) {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (status, body) = self.ask("GET", path, client, None).await;
        panic!("{path} never answered as expected: {status} {body}");
    }

    async fn create(&self) {
        let (status, body) = self
            .ask(
                "POST",
                "/v1/paper/accounts",
                "operator",
                Some(json!({"alias": "alpha", "cash": "100000"})),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        self.until("/v1/accounts", "operator", |_, b| paper_alpha(b).is_some())
            .await;
    }
}

fn paper_alpha(listing: &Value) -> Option<Value> {
    listing["accounts"]
        .as_array()?
        .iter()
        .find(|a| a["venue"] == "paper" && a["alias"] == "alpha")
        .cloned()
}

fn order(id: &str, extra: Value) -> Value {
    let mut body = json!({
        "client_order_id": id,
        "venue": "hyperliquid",
        "ticker": "BTC",
        "side": "buy",
        "size": "0.05",
        "type": "market",
    });
    for (k, v) in extra.as_object().unwrap() {
        body[k] = v.clone();
    }
    body
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paper_account_is_seen_only_by_clients_granted_paper_data() {
    let rig = rig().await;
    // The watcher may not create one, and nothing is published.
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/paper/accounts",
            "watcher",
            Some(json!({"alias": "alpha", "cash": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    rig.create().await;

    let listed = rig
        .until("/v1/accounts", "operator", |_, b| paper_alpha(b).is_some())
        .await;
    let alpha = paper_alpha(&listed).unwrap();
    assert_eq!(alpha["paper"], true);
    // A paper account says no ledger read: `null` (`account-data-access`).
    assert_eq!(alpha["events_read_micros"], Value::Null);
    assert_eq!(alpha["epoch"], 1);

    // galata-risk reads paper accounts, marked paper, to measure each as a
    // book of its own; it never writes one (`add-strategy-risk`, D3).
    let (_, listed) = rig.ask("GET", "/v1/accounts", "risk", None).await;
    assert_eq!(paper_alpha(&listed).unwrap()["paper"], true, "{listed}");
    let (status, _) = rig
        .ask("GET", "/v1/accounts/paper/alpha/now", "risk", None)
        .await;
    assert_eq!(status, StatusCode::OK);
    for (method, path, body) in [
        (
            "POST",
            "/v1/paper/accounts",
            Some(json!({"alias": "beta", "cash": "1000"})),
        ),
        (
            "POST",
            "/v1/paper/accounts/alpha/reset",
            Some(json!({"cash": "1000"})),
        ),
        (
            "POST",
            "/v1/paper/accounts/alpha/orders",
            Some(
                json!({"client_order_id": "r1", "venue": "hyperliquid", "ticker": "BTC",
                "side": "buy", "size": "0.01", "type": "market"}),
            ),
        ),
        ("DELETE", "/v1/paper/accounts/alpha/orders", None),
        ("DELETE", "/v1/paper/accounts/alpha/orders/r1", None),
    ] {
        let (status, body) = rig.ask(method, path, "risk", body).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path}: {body}");
    }

    // The watcher reads them too (`add-algo-trade-alerts`), and writes none.
    let (_, listed) = rig.ask("GET", "/v1/accounts", "watcher", None).await;
    assert!(paper_alpha(&listed).is_some(), "watcher: {listed}");
    let now = galata_markets::now_micros();
    for path in [
        "/v1/accounts/paper/alpha/now".to_string(),
        format!(
            "/v1/accounts/paper/alpha/fills?from={}&to={now}",
            now - 86_400_000_000
        ),
    ] {
        let (status, body) = rig.ask("GET", &path, "watcher", None).await;
        assert_eq!(status, StatusCode::OK, "watcher: {path}: {body}");
    }

    // A second create of the same alias is refused.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts",
            "operator",
            Some(json!({"alias": "alpha", "cash": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts",
            "operator",
            Some(json!({"alias": "alpha.1", "cash": "1"})),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        body["error"].as_str().unwrap().contains("not a token"),
        "{body}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_is_checked_placed_once_and_filled() {
    let rig = rig().await;
    rig.create().await;
    let path = "/v1/paper/accounts/alpha/orders";

    // Refused before anything is published, each naming its rule.
    for (body, says) in [
        (
            order("x1", json!({"type": "limit", "limit_price": "1000.5"})),
            "price grid",
        ),
        (order("x2", json!({"size": "0.000001"})), "size step"),
        (order("x3", json!({"size": "0.001"})), "minimum value"),
        (order("x4", json!({"size": 0.05})), "never a JSON number"),
        (order("x5", json!({"venue": "rh-chain"})), "unsupported"),
        (order("x6", json!({"ticker": "PURR/USDC"})), "unsupported"),
        (order("x.7", json!({})), "not a token"),
    ] {
        let (status, answer) = rig.ask("POST", path, "operator", Some(body)).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{answer}");
        assert!(
            answer["error"].as_str().unwrap().contains(says),
            "{says}: {answer}"
        );
    }

    // An omitted strategy is the venue's name; a retry is the same order.
    let (status, first) = rig
        .ask("POST", path, "operator", Some(order("o-1", json!({}))))
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{first}");
    assert_eq!(first["order_id"], "o-1");
    assert_eq!(first["strategy"], "hyperliquid");
    let (_, again) = rig
        .ask("POST", path, "operator", Some(order("o-1", json!({}))))
        .await;
    assert_eq!(again["order_id"], "o-1");
    assert_eq!(again["duplicate"], true);

    let filled = rig
        .until("/v1/paper/accounts/alpha/orders/o-1", "operator", |s, b| {
            s == StatusCode::OK && b["status"] == "filled"
        })
        .await;
    assert_eq!(filled["filled"], "0.05");
    assert_eq!(filled["average_price"], "1001");
    assert_eq!(filled["fills"].as_array().unwrap().len(), 1, "placed once");
    assert_eq!(filled["strategy"], "hyperliquid");

    // A named strategy, a resting limit, then a cancel.
    let (status, _) = rig
        .ask(
            "POST",
            path,
            "operator",
            Some(order(
                "o-2",
                json!({"type": "limit", "limit_price": "900", "strategy": "basis-carry"}),
            )),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    let resting = rig
        .until("/v1/paper/accounts/alpha/orders/o-2", "operator", |s, b| {
            s == StatusCode::OK && b["status"] == "open"
        })
        .await;
    assert_eq!(resting["remaining"], "0.05");
    assert_eq!(resting["strategy"], "basis-carry");
    let (status, _) = rig
        .ask(
            "PATCH",
            "/v1/paper/accounts/alpha/orders/o-2",
            "operator",
            Some(json!({"price": "950"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    rig.until("/v1/paper/accounts/alpha/orders/o-2", "operator", |_, b| {
        b["limit_price"] == "950"
    })
    .await;
    let (status, _) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/alpha/orders/o-2",
            "operator",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    rig.until("/v1/paper/accounts/alpha/orders/o-2", "operator", |_, b| {
        b["status"] == "cancelled"
    })
    .await;
    let (status, answer) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/alpha/orders/o-2",
            "operator",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert!(
        answer["error"].as_str().unwrap().contains("is cancelled"),
        "{answer}"
    );
    let (status, _) = rig
        .ask(
            "DELETE",
            "/v1/paper/accounts/alpha/orders/o-1",
            "operator",
            None,
        )
        .await;
    assert_eq!(
        status,
        StatusCode::CONFLICT,
        "a filled order cannot be cancelled"
    );

    // The watcher places nothing.
    let (status, _) = rig
        .ask("POST", path, "watcher", Some(order("w-1", json!({}))))
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reset_starts_the_next_epoch_and_keeps_the_last_readable() {
    let rig = rig().await;
    rig.create().await;
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/alpha/orders",
            "operator",
            Some(order("o-1", json!({}))),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED);
    rig.until("/v1/paper/accounts/alpha/orders/o-1", "operator", |_, b| {
        b["status"] == "filled"
    })
    .await;

    let (status, answer) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/alpha/reset",
            "operator",
            Some(json!({"cash": "50000"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
    assert_eq!(answer["epoch"], 2);
    rig.until("/v1/accounts", "operator", |_, b| {
        paper_alpha(b).is_some_and(|a| a["epoch"] == 2)
    })
    .await;

    let day = 86_400_000_000i64;
    let window = format!("from={}&to={}", now() - 29 * day, now() + day);
    let newest = rig
        .until(
            &format!("/v1/accounts/paper/alpha/fills?{window}"),
            "operator",
            |s, _| s == StatusCode::OK,
        )
        .await;
    assert_eq!(newest["epoch"], 2);
    assert_eq!(
        newest["rows"].as_array().unwrap().len(),
        0,
        "epoch 2 holds no fill"
    );
    let first = rig
        .until(
            &format!("/v1/accounts/paper/alpha/fills?{window}&epoch=1"),
            "operator",
            |s, _| s == StatusCode::OK,
        )
        .await;
    assert_eq!(
        first["rows"].as_array().unwrap().len(),
        1,
        "epoch 1's fill is still readable"
    );
    let (status, _) = rig
        .ask(
            "GET",
            &format!("/v1/accounts/paper/alpha/fills?{window}&epoch=3"),
            "operator",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paper_account_does_not_exist_for_a_client_without_paper_reads() {
    // Paper reads granted without the watcher: to it, no paper account is held.
    let rig = rig_reading_paper(&["controlboard", "operator", "risk"]).await;
    rig.create().await;
    rig.until("/v1/accounts", "operator", |_, b| paper_alpha(b).is_some())
        .await;
    for client in ["watcher"] {
        let (_, listed) = rig.ask("GET", "/v1/accounts", client, None).await;
        assert!(
            paper_alpha(&listed).is_none(),
            "{client} sees no paper account: {listed}"
        );
        let (status, _) = rig
            .ask("GET", "/v1/accounts/paper/alpha/now", client, None)
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{client}: not held");
        let (status, _) = rig
            .ask(
                "GET",
                "/v1/accounts/paper/alpha/fills?from=0&to=9000000000000000",
                client,
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        let (status, _) = rig
            .ask(
                "GET",
                "/v1/accounts/live?accounts=paper/alpha",
                client,
                None,
            )
            .await;
        assert_eq!(status, StatusCode::NOT_FOUND);
    }
}
