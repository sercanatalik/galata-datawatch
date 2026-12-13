//! `risk-data-access`, against a real `nats-server` (the broker's own test
//! harness, shared by path), through galata-markets' own router
//! (`add-risk-controls`, task 2.3). galata-risk is played by its own identity,
//! publishing under `risk.book.`.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::StreamExt;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_RISK,
    GALATA_RISK_INBOX, streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_markets::access::{RiskGrant, Tokens, token_var};
use galata_markets::{Markets, app, routes};
use serde_json::{Value, json};
use support::{Broker, connect_with};
use tower::ServiceExt;

struct Stand;

impl SecretSource for Stand {
    fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
        Ok(Secret::new(format!("stand-in-{name}")))
    }
}

fn bearer(client: &str) -> String {
    format!("Bearer stand-in-{}", token_var(client))
}

struct Harness {
    _broker: Broker,
    _tape: tempfile::TempDir,
    risk: async_nats::jetstream::Context,
    markets: Arc<Markets>,
}

impl Harness {
    async fn start() -> Harness {
        let broker = Broker::start();
        let admin = connect_with(
            &broker,
            BUS_ADMIN,
            async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
        )
        .await;
        streams::apply(&admin).await;
        let risk = async_nats::jetstream::new(
            connect_with(
                &broker,
                GALATA_RISK,
                async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_RISK_INBOX),
            )
            .await,
        );
        let bus = connect_with(
            &broker,
            GALATA_MARKETS,
            async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_MARKETS_INBOX),
        )
        .await;
        let tape = tempfile::tempdir().unwrap();
        let mut markets = Markets::over(tape.path().to_path_buf());
        markets.bus = Some(bus);
        Harness {
            _broker: broker,
            _tape: tape,
            risk,
            markets: Arc::new(markets),
        }
    }

    async fn publish(&self, subject: &str, body: Value) {
        self.risk
            .publish(subject.to_string(), body.to_string().into())
            .await
            .unwrap()
            .await
            .expect("stored");
    }

    async fn get(&self, client: &str, path: &str, last: Option<u64>) -> (StatusCode, Body) {
        let app = app(
            Tokens::from_source(&Stand).unwrap(),
            routes(self.markets.clone()),
        );
        let mut request = Request::get(path).header("Authorization", bearer(client));
        if let Some(last) = last {
            request = request.header("Last-Event-ID", last.to_string());
        }
        let response = app
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        (response.status(), response.into_body())
    }
}

fn measurement(var: f64) -> Value {
    json!({"schema": 1, "measured_at": 1, "var_99_usd": var, "limits": {"var_99": {"state": "within"}}})
}

/// `n` server-sent events: `(id, data)`.
async fn events(body: Body, n: usize) -> Vec<(u64, Value)> {
    let mut frames = body.into_data_stream();
    let mut carried = String::new();
    let mut out = Vec::new();
    while out.len() < n {
        let frame = tokio::time::timeout(std::time::Duration::from_secs(5), frames.next())
            .await
            .expect("an event within 5 s")
            .expect("the stream is open")
            .unwrap();
        carried.push_str(&String::from_utf8_lossy(&frame));
        while let Some(end) = carried.find("\n\n") {
            let block: String = carried.drain(..end + 2).collect();
            let fields: BTreeMap<&str, &str> = block
                .lines()
                .filter_map(|l| l.split_once(':'))
                .map(|(k, v)| (k, v.trim_start()))
                .collect();
            if let (Some(id), Some(data)) = (fields.get("id"), fields.get("data")) {
                out.push((id.parse().unwrap(), serde_json::from_str(data).unwrap()));
            }
        }
    }
    out
}

#[tokio::test]
async fn the_net_exposure_and_each_sub_books_vega_are_served_as_published() {
    // redesign-desk-risk: galata-markets passes the new figures on unchanged.
    let h = Harness::start().await;
    let mut m = measurement(100.0);
    m["net_usd"] = json!(-4000.0);
    m["books"] = json!([
        {"name": "Options", "vega_usd": 12.5, "vega_unmeasured": []},
        {"name": "Main", "vega_usd": null,
         "vega_unmeasured": [{"what": "example option", "why": "the venue states no vega for it"}]},
    ]);
    h.publish("risk.book.figures", m).await;
    let (status, body) = h.get("controlboard", "/v1/risk", None).await;
    assert_eq!(status, StatusCode::OK);
    let answer: Value =
        serde_json::from_slice(&axum::body::to_bytes(body, 1 << 20).await.unwrap()).unwrap();
    assert_eq!(answer["measurement"]["net_usd"], -4000.0);
    assert_eq!(answer["measurement"]["books"][0]["vega_usd"], 12.5);
    assert_eq!(answer["measurement"]["books"][1]["vega_usd"], Value::Null);
}

#[tokio::test]
async fn the_newest_measurement_is_served_with_its_position() {
    let h = Harness::start().await;
    let (status, _) = h.get("controlboard", "/v1/risk", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "nothing measured yet");
    h.publish("risk.book.figures", measurement(100.0)).await;
    h.publish(
        "risk.book.limits",
        json!({"limit": "var_99", "from": "within", "to": "breached"}),
    )
    .await;
    h.publish("risk.book.figures", measurement(200.0)).await;
    let (status, body) = h.get("controlboard", "/v1/risk", None).await;
    assert_eq!(status, StatusCode::OK);
    let answer: Value =
        serde_json::from_slice(&axum::body::to_bytes(body, 1 << 20).await.unwrap()).unwrap();
    assert_eq!(
        answer["position"], 3,
        "the newest figures, not the limit change after the first"
    );
    assert_eq!(answer["measurement"]["var_99_usd"], 200.0);
}

#[tokio::test]
async fn a_schema_2_measurement_is_served_unchanged() {
    // extend-book-risk D6: galata-markets serves the message as published.
    let h = Harness::start().await;
    let m = json!({
        "schema": 2, "measured_at": 1, "var_99_usd": 10.0,
        "breakdown": [{"factor": "HYPE", "spot_usd": 4000.0, "perp_usd": 2000.0, "options_usd": 0.0, "net_usd": 6000.0,
                       "legs": [{"venue": "hyperliquid", "account": "a", "instrument": "HYPE", "leg": "spot", "units": 100.0, "usd": 4000.0}]}],
        "options": {"gamma_loss_99_usd": 195.0, "vega_loss_usd": 300.0, "vega_shock_points": 5.0, "underlyings": [], "unmeasured": []},
        "stablecoins": [{"venue": "derive-xyz", "account": "s", "asset": "USDC", "amount": 5000.0}],
        "limits": {}
    });
    h.publish("risk.book.figures", m.clone()).await;
    let (status, body) = h.get("controlboard", "/v1/risk", None).await;
    assert_eq!(status, StatusCode::OK);
    let answer: Value =
        serde_json::from_slice(&axum::body::to_bytes(body, 1 << 20).await.unwrap()).unwrap();
    assert_eq!(answer["measurement"], m);
}

#[tokio::test]
async fn a_client_without_the_grant_is_refused() {
    let h = Harness::start().await;
    h.publish("risk.book.figures", measurement(100.0)).await;
    // The routes answering the watcher alone: controlboard's valid token is forbidden.
    let narrowed = app(
        Tokens::from_source(&Stand).unwrap(),
        galata_markets::risk::routes(h.markets.clone(), RiskGrant(&["watcher"])),
    );
    let response = narrowed
        .oneshot(
            Request::get("/v1/risk")
                .header("Authorization", bearer("controlboard"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let text = axum::body::to_bytes(response.into_body(), 1 << 16)
        .await
        .unwrap();
    assert!(
        !String::from_utf8_lossy(&text).contains("var"),
        "the refusal says nothing of the book"
    );
}

#[tokio::test]
async fn the_live_stream_resumes_after_its_last_event() {
    let h = Harness::start().await;
    for var in [1.0, 2.0, 3.0] {
        h.publish("risk.book.figures", measurement(var)).await;
    }
    // A client that saw position 1 reconnects: 2 and 3, then what comes next.
    let (status, body) = h.get("watcher", "/v1/risk/live", Some(1)).await;
    assert_eq!(status, StatusCode::OK);
    let reader = tokio::spawn(events(body, 3));
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    h.publish(
        "risk.book.limits",
        json!({"limit": "gross", "from": "within", "to": "breached"}),
    )
    .await;
    let got = reader.await.unwrap();
    assert_eq!(
        got.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![2, 3, 4]
    );
    assert_eq!(got[0].1["var_99_usd"], 2.0);
    assert_eq!(got[2].1["to"], "breached");
}

#[tokio::test]
async fn asking_from_before_the_first_message_replays_the_window() {
    // (A position older than the window is refused, as the account stream's
    // is; the test identities cannot purge the stream to move its start, so
    // that refusal is the accounts route's tested code, mirrored.)
    let h = Harness::start().await;
    h.publish("risk.book.figures", measurement(1.0)).await;
    h.publish("risk.book.figures", measurement(2.0)).await;
    let (status, body) = h.get("watcher", "/v1/risk/live?after=0", None).await;
    assert_eq!(status, StatusCode::OK);
    let got = events(body, 2).await;
    assert_eq!(
        got.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
        vec![1, 2]
    );
}

#[tokio::test]
async fn galata_risk_is_granted_account_data() {
    // The modified account-data-access: galata-risk reads the book's positions.
    let h = Harness::start().await;
    let (status, _) = h.get("risk", "/v1/accounts", None).await;
    assert_eq!(status, StatusCode::OK);
}

// ---- add-strategy-risk ------------------------------------------------------------

async fn answer(body: Body) -> Value {
    serde_json::from_slice(&axum::body::to_bytes(body, 1 << 20).await.unwrap()).unwrap()
}

#[tokio::test]
async fn the_books_measurement_carries_its_strategies_as_published() {
    let h = Harness::start().await;
    let mut m = measurement(1000.0);
    m["strategies"] = json!([{"strategy": "trend", "exposure_usd": {"BTC": 60000.0},
        "var_alone_usd": 1500.0, "var_share_usd": 1500.0, "share_pct": 150.0}]);
    m["unattributed"] = Value::Null;
    m["diversification_usd"] = json!(500.0);
    m["strategies_unmeasured"] = json!([]);
    h.publish("risk.book.figures", m.clone()).await;
    let (status, body) = h.get("controlboard", "/v1/risk", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(answer(body).await["measurement"], m);
}

#[tokio::test]
async fn a_paper_accounts_measurement_is_served_to_the_clients_granted_paper_reads() {
    let h = Harness::start().await;
    let (status, _) = h.get("controlboard", "/v1/risk/paper/alpha", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "not measured yet");
    h.publish("risk.book.figures", measurement(1000.0)).await;
    let mut paper = measurement(30.0);
    paper["account"] = json!("paper/alpha");
    h.publish("risk.paper.alpha.figures", paper.clone()).await;
    h.publish("risk.paper.beta.figures", measurement(7.0)).await;
    let (status, body) = h.get("controlboard", "/v1/risk/paper/alpha", None).await;
    assert_eq!(status, StatusCode::OK);
    let a = answer(body).await;
    assert_eq!(
        (a["position"].clone(), a["measurement"].clone()),
        (json!(2), paper)
    );
    // The book's measurement is still the book's, not the newest paper one.
    let (_, body) = h.get("controlboard", "/v1/risk", None).await;
    assert_eq!(answer(body).await["measurement"]["var_99_usd"], 1000.0);
    // The watcher is granted paper reads (`add-algo-trade-alerts`).
    let (status, _) = h.get("watcher", "/v1/risk/paper/alpha", None).await;
    assert_eq!(status, StatusCode::OK);
    // A name that is no subject token is no account.
    let (status, _) = h.get("controlboard", "/v1/risk/paper/a.b", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_live_stream_carries_no_paper_measurement() {
    let h = Harness::start().await;
    let (status, body) = h.get("watcher", "/v1/risk/live?after=0", None).await;
    assert_eq!(status, StatusCode::OK);
    h.publish("risk.paper.alpha.figures", measurement(30.0))
        .await;
    h.publish("risk.book.figures", measurement(1000.0)).await;
    let got = events(body, 1).await;
    assert_eq!(got[0].0, 2, "the book's, after the paper one");
    assert_eq!(got[0].1["var_99_usd"], 1000.0);
}
