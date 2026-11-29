//! `strategy-attribution` and `strategy-drilldown` against a real
//! `nats-server`, with the real galata-paper filling what galata-markets
//! accepts (`add-strategy-attribution`, tasks 3 and 4). The harness is
//! `paper_live.rs`'s.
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

impl Rig {
    /// Place a market order and wait for its fill.
    async fn filled(&self, id: &str, extra: Value) {
        let (status, body) = self
            .ask(
                "POST",
                "/v1/paper/accounts/alpha/orders",
                "operator",
                Some(order(id, extra)),
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        let day = 86_400_000_000;
        self.until(
            &format!(
                "/v1/accounts/paper/alpha/fills?from={}&to={}",
                now() - day,
                now() + day
            ),
            "operator",
            |_, b| {
                b["rows"]
                    .as_array()
                    .is_some_and(|r| r.iter().any(|f| f["order_id"] == id))
            },
        )
        .await;
    }

    async fn strategies(&self, query: &str) -> Value {
        let (status, body) = self
            .ask(
                "GET",
                &format!("/v1/strategies/paper/alpha{query}"),
                "operator",
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        body
    }
}

/// Each strategy's BTC position, by name.
fn sizes(listing: &Value, rig_instruments: &[(String, Value)]) -> Vec<(String, String)> {
    let _ = listing;
    rig_instruments
        .iter()
        .map(|(s, i)| {
            (
                s.clone(),
                i["instruments"][0]["size"]
                    .as_str()
                    .unwrap_or("")
                    .to_string(),
            )
        })
        .collect()
}

fn names(listing: &Value) -> Vec<String> {
    let mut names: Vec<String> = listing["strategies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["strategy"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    names
}

async fn instruments(rig: &Rig, listing: &Value) -> Vec<(String, Value)> {
    let mut out = Vec::new();
    for name in names(listing) {
        let (status, body) = rig
            .ask(
                "GET",
                &format!("/v1/strategies/paper/alpha/{name}"),
                "operator",
                None,
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        out.push((name, body));
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn orders_are_grouped_by_strategy_moved_renamed_and_drilled_into_fills() {
    let rig = rig().await;
    rig.create().await;
    rig.filled("101", json!({"strategy": "trend", "size": "0.05"}))
        .await;
    // Read once, so a fold is cached; the next fill must invalidate it.
    let first = rig.strategies("").await;
    // The README's example is this answer: its fields, and its figures for
    // 0.05 BTC bought at 1,001 against a 1,000/1,001 quote, with no fee.
    let trend = &first["strategies"][0];
    assert_eq!(
        (
            trend["unrealised"].as_str(),
            trend["total"].as_str(),
            trend["stale"].as_bool()
        ),
        (Some("-0.025"), Some("-0.025"), Some(false)),
        "{first}"
    );
    assert_eq!(trend["exposure"]["BTC"]["perp"], "50.025", "{first}");
    assert_eq!(names(&first), ["trend"]);
    rig.filled("102", json!({"size": "0.03"})).await;

    // Placed strategies, the default the venue's name.
    let listing = rig.strategies("").await;
    assert_eq!(names(&listing), ["hyperliquid", "trend"], "{listing}");
    assert_eq!(listing["epoch"], 1);
    assert!(listing["computed_at"].is_i64() && listing["position"].is_u64());
    let each = instruments(&rig, &listing).await;
    assert_eq!(
        sizes(&listing, &each),
        [
            ("hyperliquid".into(), "0.03".into()),
            ("trend".into(), "0.05".into())
        ]
    );

    // Down to the fills, each with its order id.
    let (_, fills) = rig
        .ask(
            "GET",
            "/v1/strategies/paper/alpha/trend/fills?ticker=BTC",
            "operator",
            None,
        )
        .await;
    let ids: Vec<&str> = fills["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["order_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["101"], "{fills}");

    // The watcher may not move one; nothing is stored.
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/paper/alpha/orders/102",
            "watcher",
            Some(json!({"strategy": "trend"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // A name that is not a token is refused.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/strategies/paper/alpha/orders/102",
            "operator",
            Some(json!({"strategy": "basis.carry"})),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");

    // Two moves: the history keeps both, with client and time.
    for (to, client) in [("momentum", "operator"), ("trend", "controlboard")] {
        let (status, body) = rig
            .ask(
                "PUT",
                "/v1/strategies/paper/alpha/orders/102",
                client,
                Some(json!({"strategy": to})),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let (_, history) = rig
        .ask(
            "GET",
            "/v1/strategies/paper/alpha/orders/102/history",
            "operator",
            None,
        )
        .await;
    let changes = history["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{history}");
    assert_eq!(
        (
            changes[0]["from"].as_str(),
            changes[0]["strategy"].as_str(),
            changes[0]["by"].as_str()
        ),
        (Some("hyperliquid"), Some("momentum"), Some("operator"))
    );
    assert_eq!(
        (
            changes[1]["from"].as_str(),
            changes[1]["strategy"].as_str(),
            changes[1]["by"].as_str()
        ),
        (Some("momentum"), Some("trend"), Some("controlboard"))
    );
    assert!(changes[1]["at"].as_i64() >= changes[0]["at"].as_i64());

    // Moves at once: each is compare-and-set on the key, retried once, so
    // both land and the history keeps both.
    let (one, two) = tokio::join!(
        rig.ask(
            "PUT",
            "/v1/strategies/paper/alpha/orders/101",
            "operator",
            Some(json!({"strategy": "x1"}))
        ),
        rig.ask(
            "PUT",
            "/v1/strategies/paper/alpha/orders/101",
            "operator",
            Some(json!({"strategy": "x2"}))
        ),
    );
    assert_eq!(
        (one.0, two.0),
        (StatusCode::OK, StatusCode::OK),
        "{one:?} {two:?}"
    );
    let (_, history) = rig
        .ask(
            "GET",
            "/v1/strategies/paper/alpha/orders/101/history",
            "operator",
            None,
        )
        .await;
    assert_eq!(history["changes"].as_array().unwrap().len(), 2, "{history}");
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/paper/alpha/orders/101",
            "operator",
            Some(json!({"strategy": "trend"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);

    // A move restates history: both fills are now under `trend`.
    let listing = rig.strategies("").await;
    assert_eq!(names(&listing), ["trend"], "{listing}");
    let each = instruments(&rig, &listing).await;
    assert_eq!(sizes(&listing, &each), [("trend".into(), "0.08".into())]);

    // A list with an unknown order moves none of them.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/strategies/paper/alpha/move",
            "operator",
            Some(json!({"order_ids": ["101", "999"], "strategy": "carry"})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(names(&rig.strategies("").await), ["trend"]);

    // Clearing returns the order to the strategy it was placed with.
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/strategies/paper/alpha/orders/102",
            "operator",
            None,
        )
        .await;
    assert_eq!(
        (status, body["strategy"].as_str()),
        (StatusCode::OK, Some("hyperliquid")),
        "{body}"
    );
    assert_eq!(names(&rig.strategies("").await), ["hyperliquid", "trend"]);

    // Renaming a default strategy moves every order it holds.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/strategies/paper/alpha/rename",
            "operator",
            Some(json!({"from": "hyperliquid", "to": "carry"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["moved"], json!(["102"]));
    assert_eq!(names(&rig.strategies("").await), ["carry", "trend"]);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_account_is_not_yet_attributed_and_a_reset_starts_a_new_drilldown() {
    let rig = rig().await;
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/main/orders/1",
            "operator",
            Some(json!({"strategy": "trend"})),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"]
            .as_str()
            .unwrap()
            .starts_with("not_yet_attributed"),
        "{body}"
    );
    let (status, _) = rig
        .ask("GET", "/v1/strategies/hyperliquid/main", "operator", None)
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    // A client not granted paper data finds no paper account.
    let (status, _) = rig
        .ask("GET", "/v1/strategies/paper/alpha", "watcher", None)
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    rig.create().await;
    rig.filled("201", json!({"strategy": "trend"})).await;
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/paper/accounts/alpha/reset",
            "operator",
            Some(json!({"cash": "50000"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    let listing = rig
        .until("/v1/strategies/paper/alpha", "operator", |s, b| {
            s == StatusCode::OK && b["epoch"] == 2
        })
        .await;
    assert_eq!(
        names(&listing),
        Vec::<String>::new(),
        "epoch 2 holds nothing yet: {listing}"
    );
    let first = rig.strategies("?epoch=1").await;
    assert_eq!(names(&first), ["trend"], "{first}");
    let (status, _) = rig
        .ask(
            "GET",
            "/v1/strategies/paper/alpha?epoch=3",
            "operator",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}
