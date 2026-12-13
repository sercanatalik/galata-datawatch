//! **The real book apart from each paper account, live** (`add-strategy-risk`,
//! task 5.2): a broker, galata-paper and galata-markets on a socket, and
//! galata-risk's own binary measuring them.
//!
//! ```text
//!   ledger: hyperliquid/acct holds 0.5 BTC ──┐
//!   operator buys 0.05 BTC on paper/alpha ───┼─> galata-markets <── galata-risk ─> risk.book.figures
//!   capture: BTC quoted at 1000/1001 ────────┘                                  └─> risk.paper.alpha.figures
//! ```
//!
//! The gross limit sits between the real book's gross and the gross with the
//! paper account folded in: within it, the book was measured without paper.
//! Every figure is synthetic.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::str::FromStr;
use std::time::Duration;

use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, GALATA_RISK, Subject,
    password_var, streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_markets::access::{Tokens, token_var};
use galata_markets::{Markets, app, routes};
use galata_paper::core::Config;
use galata_paper::run::{Settings, run};
use galata_wire::{Envelope, Event, Instrument, Num, Quote, Ticker, Venue};
use serde_json::{Value, json};
use support::{Broker, TEST_LEDGER, connect, connect_with};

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

/// The capture, publishing BTC's terms and a quote.
async fn capture(broker: &Broker) {
    let client = connect(broker, "datawatch-hyperliquid").await;
    let instrument = Event::Instrument(Instrument {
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
    });
    let quote = Event::Quote(Quote {
        bid_px: Some(n("1000")),
        ask_px: Some(n("1001")),
        bid_sz: Some(n("50")),
        ask_sz: Some(n("50")),
        bid_spread: None,
        ask_spread: None,
    });
    for event in [instrument, quote] {
        let at = now();
        let e = Envelope::new(
            Venue::new("hyperliquid").unwrap(),
            Ticker::new("BTC").unwrap(),
            Some(at),
            at,
            event,
        );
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

/// The ledger stating `hyperliquid/acct` holds `size` BTC.
async fn real_btc(broker: &Broker, size: &str) {
    let js = async_nats::jetstream::new(connect(broker, TEST_LEDGER).await);
    let position: galata_wire::Position =
        serde_json::from_value(json!({"ticker": "BTC", "size": size})).unwrap();
    let at = now();
    let envelope = Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        galata_wire::Account::new("acct").unwrap(),
        Some(at),
        at,
        Event::StateSet(
            galata_wire::StateSet::of(
                galata_wire::Kind::Positions,
                vec![Event::Position(position)],
            )
            .unwrap(),
        ),
    );
    let subject = format!("accounts.hyperliquid.acct.{}", envelope.kind().as_str());
    js.publish(subject, galata_broker::encode(&envelope).unwrap().into())
        .await
        .unwrap()
        .await
        .expect("stored");
}

struct Http {
    base: String,
    client: reqwest::Client,
}

impl Http {
    async fn ask(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut request = self
            .client
            .request(method, format!("{}{path}", self.base))
            .bearer_auth(format!("stand-in-{}", token_var("operator")));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        let text = response.text().await.unwrap();
        (
            status,
            serde_json::from_str(&text).unwrap_or(Value::String(text)),
        )
    }

    /// Ask until `ok` holds, for up to `secs` seconds.
    async fn until(&self, path: &str, secs: u64, ok: impl Fn(u16, &Value) -> bool) -> Value {
        for _ in 0..secs * 5 {
            let (status, body) = self.ask(reqwest::Method::GET, path, None).await;
            if ok(status, &body) {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let (status, body) = self.ask(reqwest::Method::GET, path, None).await;
        panic!("{path} never answered as expected: {status} {body}");
    }
}

/// One factor's breakdown in a measurement.
fn btc_legs(m: &Value) -> Vec<(String, String, f64)> {
    m["breakdown"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|b| b["factor"] == "BTC")
        .flat_map(|b| b["legs"].as_array().unwrap().clone())
        .map(|l| {
            (
                l["venue"].as_str().unwrap().to_string(),
                l["account"].as_str().unwrap().to_string(),
                l["units"].as_f64().unwrap(),
            )
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paper_account_is_measured_apart_from_the_real_book() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    capture(&broker).await;
    real_btc(&broker, "0.5").await;

    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(run(
        Settings {
            broker_url: broker.url(),
            password: support::password("paper"),
            root: dir.path().join("paper"),
            tape: dir.path().join("paper-tape"),
            status: None,
            config: Config::default(),
            checkpoint_micros: 600_000_000,
            projection_every: Duration::from_secs(3600),
        },
        async {
            let _ = stopped.await;
        },
    ));

    // galata-markets, on a socket galata-risk can reach.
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
    let router = app(
        Tokens::from_source(&Stand).unwrap(),
        routes(std::sync::Arc::new(markets)),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let base = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await });
    let http = Http {
        base: base.clone(),
        client: reqwest::Client::new(),
    };

    // The paper account buys 0.05 BTC.
    let (status, body) = http
        .ask(
            reqwest::Method::POST,
            "/v1/paper/accounts",
            Some(json!({"alias": "alpha", "cash": "100000"})),
        )
        .await;
    assert_eq!(status, 201, "{body}");
    http.until("/v1/accounts", 10, |_, b| {
        b["accounts"]
            .as_array()
            .is_some_and(|a| a.iter().any(|a| a["alias"] == "alpha"))
    })
    .await;
    let (status, body) = http
        .ask(
            reqwest::Method::POST,
            "/v1/paper/accounts/alpha/orders",
            Some(
                json!({"client_order_id": "p1", "venue": "hyperliquid", "ticker": "BTC",
                        "side": "buy", "size": "0.05", "type": "market", "strategy": "algo"}),
            ),
        )
        .await;
    assert_eq!(status, 202, "{body}");
    http.until("/v1/accounts/paper/alpha/now", 10, |s, b| {
        s == 200
            && b["kinds"]["positions"]["rows"]
                .as_array()
                .is_some_and(|r| r.iter().any(|p| p["ticker"] == "BTC"))
    })
    .await;
    http.until("/v1/accounts/hyperliquid/acct/now", 10, |s, _| s == 200)
        .await;

    // galata-risk's own binary. The real book's gross is ~500, and ~550 with
    // the paper account: the limit sits between.
    let config = format!(
        "[broker]\nurl = \"{}\"\n\n[risk]\nmax_gross_usd = 525\n",
        broker.url()
    );
    let config_path = dir.path().join("datawatch.toml");
    std::fs::write(&config_path, config).unwrap();
    let mut risk = std::process::Command::new(env!("CARGO_BIN_EXE_galata-risk"))
        .args(["--markets", &base])
        .env("GALATA_CONFIG", &config_path)
        .env_remove("GALATA_CONFIG_DOCUMENT")
        .env(token_var("risk"), format!("stand-in-{}", token_var("risk")))
        .env(password_var(GALATA_RISK), support::password(GALATA_RISK))
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .expect("galata-risk starts");

    let book = http
        .until("/v1/risk", 30, |s, b| {
            s == 200 && b["measurement"].is_object()
        })
        .await;
    let paper = http
        .until("/v1/risk/paper/alpha", 30, |s, b| {
            s == 200 && b["measurement"].is_object()
        })
        .await;
    // Stopped by its own handle: never by name.
    let _ = risk.kill();
    let _ = risk.wait();
    let _ = stop.send(());

    let book = &book["measurement"];
    assert_eq!(
        btc_legs(book),
        vec![("hyperliquid".into(), "acct".into(), 0.5)],
        "the book's BTC is the real account's alone: {book}"
    );
    assert_eq!(book["limits"]["gross"]["state"], "within", "{book}");
    assert!(book.get("account").is_none());

    let paper = &paper["measurement"];
    assert_eq!(paper["account"], "paper/alpha");
    assert_eq!(
        btc_legs(paper),
        vec![("hyperliquid".into(), "alpha".into(), 0.05)],
        "{paper}"
    );
    assert_eq!(paper["limits"], json!({}), "a paper account has no limits");
}
