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
use support::{Broker, TEST_LEDGER, connect, connect_with};
use tower::ServiceExt;

/// Whether every account is answered from its bookings: these same tests, run
/// as `strategies_on_bookings_live` (`add-normalized-trade-model`, task 7.2).
fn on_bookings() -> bool {
    module_path!().starts_with("strategies_on_bookings")
}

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
    markets: Arc<Markets>,
    _dir: tempfile::TempDir,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
    /// A test whose account's bookings are meant not to be complete.
    incomplete: bool,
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
    if on_bookings() {
        for venue in ["paper", "hyperliquid", "derive-xyz"] {
            markets.bookings.insert(format!("{venue}/*"));
        }
    }
    tape(&markets.tape);
    let markets = Arc::new(markets);
    let app = app(
        Tokens::from_source(&Stand).unwrap(),
        routes(markets.clone()),
    );
    Rig {
        _broker: broker,
        app,
        markets,
        _dir: dir,
        stop: Some(stop),
        incomplete: false,
    }
}

/// What the capture has recorded of the instruments traded here.
fn tape(root: &std::path::Path) {
    use galata_datawatch::tape::{Row, Tape};
    let mut tape = Tape::open(root);
    let at = now();
    for (seq, venue, ticker) in [
        (1_000, "hyperliquid", "BTC"),
        (9_000, "derive-xyz", "BTC-PERP"),
    ] {
        let (venue, ticker) = (Venue::new(venue).unwrap(), Ticker::new(ticker).unwrap());
        tape.take(Row {
            stream_seq: seq,
            source_recv_micros: at,
            envelope: Envelope::new(venue, ticker, None, at, instrument()),
        });
    }
    tape.commit().unwrap();
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        // Or a test would pass on bookings without having read any.
        if on_bookings() && !self.incomplete && !std::thread::panicking() {
            assert_eq!(self.markets.strategies.kept_today(), 0);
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
    // galata-paper states the position's mark a moment after the fill: wait
    // for it, as the figures below are valued at it.
    let first = rig
        .until("/v1/strategies/paper/alpha", "operator", |s, b| {
            s == StatusCode::OK && b["strategies"][0]["stale"] == false
        })
        .await;
    // A period inside the epoch: the fill is minutes old, so 24H is All.
    let day = rig.strategies("?period=24h").await;
    assert_eq!(
        (
            day["period"].as_str(),
            day["strategies"][0]["realised"].as_str()
        ),
        (Some("24h"), first["strategies"][0]["realised"].as_str()),
        "{day}"
    );
    // docs/galata-markets.md's example is this answer: its fields, and its figures for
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
    assert_eq!(trend["exposure"]["BTC"]["perp"], "50.03", "{first}");
    assert_eq!(trend["exposure"]["BTC"]["units"], 0.05, "{first}");
    let mut fields: Vec<&str> = first
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        [
            "alias",
            "computed_at",
            "epoch",
            "history_from",
            "lifetime",
            "openings_unknown",
            "period",
            "position",
            "strategies",
            "total_includes_unrealised",
            "unresolved_pairs",
            "venue"
        ],
        "docs/galata-markets.md's example names these"
    );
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
async fn a_paper_account_is_hidden_from_a_client_without_paper_reads_and_a_reset_starts_a_new_drilldown()
 {
    // The watcher, here granted no paper reads, finds no paper account.
    let rig = rig_reading_paper(&["controlboard", "operator", "risk"]).await;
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

// ---- attribute-real-accounts -------------------------------------------------------

/// The ledger publishing one of `hyperliquid/acct`'s messages, acknowledged.
async fn ledger(broker: &Broker, at: i64, event: Event) {
    let js = async_nats::jetstream::new(connect(broker, TEST_LEDGER).await);
    let envelope = Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        galata_wire::Account::new("acct").unwrap(),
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

fn real_fill(order: &str, side: &str, size: &str, price: &str) -> Event {
    Event::Fill(
        serde_json::from_value(json!({
            "market": "BTC", "side": side, "price": price, "size": size,
            "direction": if side == "bid" { "Open Long" } else { "Close Long" },
            "fee": "0", "fee_token": "USDC", "order_id": order, "trade_id": format!("t{order}"),
        }))
        .unwrap(),
    )
}

fn real_order(order: &str, client_id: Option<&str>) -> Event {
    Event::OrderUpdate(
        serde_json::from_value(json!({
            "market": "BTC", "side": "bid", "order_id": order, "client_id": client_id,
            "order_type": "Limit", "status": "filled",
        }))
        .unwrap(),
    )
}

fn btc_held(size: &str) -> Event {
    let position: galata_wire::Position =
        serde_json::from_value(json!({"ticker": "BTC", "size": size})).unwrap();
    Event::StateSet(
        galata_wire::StateSet::of(
            galata_wire::Kind::Positions,
            vec![Event::Position(position)],
        )
        .unwrap(),
    )
}

fn strategy<'a>(listing: &'a Value, name: &str) -> Option<&'a Value> {
    listing["strategies"]
        .as_array()?
        .iter()
        .find(|s| s["strategy"] == name)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_real_account_is_attributed_from_its_opening_holding_by_client_id_and_period() {
    const DAY: i64 = 86_400_000_000;
    let rig = rig().await;
    let cid = "0x00000000000000000000000000000abc";
    // Set by client id before any order carries it (the ticket's way).
    let (status, body) = rig
        .ask(
            "PUT",
            &format!("/v1/strategies/hyperliquid/acct/client-ids/{cid}"),
            "operator",
            Some(json!({"strategy": "trend"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/client-ids/abc",
            "operator",
            Some(json!({"strategy": "trend"})),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "not Hyperliquid's form"
    );

    // `trend`, by its client id: bought 1 at 90,000 and sold 0.5 at 95,000
    // twenty days ago (2,500 realised), sold 0.25 at 98,000 two days ago
    // (2,000). `hyperliquid`, by default: sold 0.5 at 92,000 two days ago.
    // The account holds 1.75 now: 2 of it older than the history.
    let broker = &rig._broker;
    let t = now();
    ledger(broker, t - 20 * DAY, real_order("501", Some(cid))).await;
    ledger(broker, t - 20 * DAY, real_fill("501", "bid", "1", "90000")).await;
    ledger(broker, t - 20 * DAY + 1, real_order("503", Some(cid))).await;
    ledger(
        broker,
        t - 20 * DAY + 1,
        real_fill("503", "ask", "0.5", "95000"),
    )
    .await;
    ledger(broker, t - 2 * DAY, real_order("505", Some(cid))).await;
    ledger(
        broker,
        t - 2 * DAY,
        real_fill("505", "ask", "0.25", "98000"),
    )
    .await;
    ledger(
        broker,
        t - 2 * DAY + 1,
        real_fill("502", "ask", "0.5", "92000"),
    )
    .await;
    ledger(broker, t, btc_held("1.75")).await;

    let all = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |s, b| {
            s == StatusCode::OK && strategy(b, "opening").is_some()
        })
        .await;
    assert_eq!(all["history_from"], json!(t - 20 * DAY), "{all}");
    assert_eq!(all["epoch"], Value::Null);
    assert_eq!(
        strategy(&all, "trend").unwrap()["realised"],
        "4500",
        "{all}"
    );
    assert_eq!(strategy(&all, "hyperliquid").unwrap()["realised"], "0");
    let week = rig
        .ask(
            "GET",
            "/v1/strategies/hyperliquid/acct?period=7d",
            "watcher",
            None,
        )
        .await
        .1;
    assert_eq!(
        strategy(&week, "trend").unwrap()["realised"],
        "2000",
        "{week}"
    );
    assert_eq!(week["total_includes_unrealised"], false);

    // The opening holding: 2 BTC, its entry not stated by any history here.
    let opening = rig
        .ask(
            "GET",
            "/v1/strategies/hyperliquid/acct/opening",
            "watcher",
            None,
        )
        .await
        .1;
    let btc = &opening["instruments"][0];
    assert_eq!(btc["opening"], "2", "{opening}");
    assert_eq!(
        (btc["size"].as_str(), btc["entry_unknown"].as_bool()),
        (Some("2"), Some(true)),
        "{opening}"
    );
    // Strategies' positions sum to the account's 1.75.
    let mut sum = Num::ZERO;
    for name in ["trend", "hyperliquid", "opening"] {
        let one = rig
            .ask(
                "GET",
                &format!("/v1/strategies/hyperliquid/acct/{name}"),
                "watcher",
                None,
            )
            .await
            .1;
        sum += n(one["instruments"][0]["size"].as_str().unwrap());
    }
    assert_eq!(sum, n("1.75"));

    // The watcher reads, and is refused a write.
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/openings/BTC",
            "watcher",
            Some(json!({"strategy": "carry"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // Moved as a whole, kept with its history, and cleared back.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/openings/BTC",
            "operator",
            Some(json!({"strategy": "carry"})),
        )
        .await;
    assert_eq!(
        (status, &body["from"]),
        (StatusCode::OK, &json!("opening")),
        "{body}"
    );
    let moved = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |_, b| {
            strategy(b, "carry").is_some()
        })
        .await;
    assert!(strategy(&moved, "opening").is_none(), "{moved}");
    let history = rig
        .ask(
            "GET",
            "/v1/strategies/hyperliquid/acct/openings/BTC/history",
            "watcher",
            None,
        )
        .await
        .1;
    assert_eq!(history["changes"][0]["by"], "operator", "{history}");
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/strategies/hyperliquid/acct/openings/BTC",
            "operator",
            None,
        )
        .await;
    assert_eq!(
        (status, &body["cleared"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
    rig.until("/v1/strategies/hyperliquid/acct", "watcher", |_, b| {
        strategy(b, "opening").is_some() && strategy(b, "carry").is_none()
    })
    .await;

    // An order moved by its id wins over its client id's strategy.
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/orders/505",
            "operator",
            Some(json!({"strategy": "momentum"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let after = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |_, b| {
            strategy(b, "momentum").is_some()
        })
        .await;
    assert_eq!(
        strategy(&after, "momentum").unwrap()["realised"],
        "0",
        "{after}"
    );

    // A real account has no epochs, and a period is one of four.
    for path in ["?epoch=1", "?period=1w"] {
        let (status, _) = rig
            .ask(
                "GET",
                &format!("/v1/strategies/hyperliquid/acct{path}"),
                "watcher",
                None,
            )
            .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path}");
    }

    // The cache follows this account alone (design D5): a read again, or
    // another account's snapshot, reads nothing; a fill, an override or a
    // changed position here reads the history again.
    let path = "/v1/strategies/hyperliquid/acct";
    let reads = || rig.markets.strategies.reads();
    rig.ask("GET", path, "watcher", None).await;
    let before = reads();
    rig.ask("GET", path, "watcher", None).await;
    assert_eq!(reads(), before, "a second read is served from the cache");
    let other = async_nats::jetstream::new(connect(broker, TEST_LEDGER).await);
    let envelope = Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        galata_wire::Account::new("other").unwrap(),
        Some(t),
        t,
        btc_held("3"),
    );
    other
        .publish(
            "accounts.hyperliquid.other.positions",
            galata_broker::encode(&envelope).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
    rig.ask("GET", path, "watcher", None).await;
    assert_eq!(reads(), before, "another account's snapshot");
    ledger(broker, t + 1, btc_held("1.5")).await;
    rig.ask("GET", path, "watcher", None).await;
    assert_eq!(reads(), before + 1, "a changed position");
    ledger(broker, t + 2, real_fill("506", "ask", "0.25", "99000")).await;
    rig.ask("GET", path, "watcher", None).await;
    assert_eq!(reads(), before + 2, "a new fill");
    rig.ask(
        "PUT",
        "/v1/strategies/hyperliquid/acct/orders/506",
        "operator",
        Some(json!({"strategy": "trend"})),
    )
    .await;
    let after = reads();
    rig.ask("GET", path, "watcher", None).await;
    assert_eq!(reads(), after + 1, "an override");

    // Renaming `opening` moves every opening holding.
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/strategies/hyperliquid/acct/rename",
            "operator",
            Some(json!({"from": "opening", "to": "legacy"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["moved"], json!(["opening:BTC"]));
    let renamed = rig
        .until(path, "watcher", |_, b| strategy(b, "legacy").is_some())
        .await;
    assert!(strategy(&renamed, "opening").is_none(), "{renamed}");
    // A client with no token issued is refused, as on every account route.
    let (status, _) = rig.ask("GET", path, "nobody", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

// ---- strategy-pnl-start -----------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_strategys_pnl_counts_from_its_start_and_its_history_stays_readable() {
    const DAY: i64 = 86_400_000_000;
    let rig = rig().await;
    let cid = "0x00000000000000000000000000000def";
    let (status, _) = rig
        .ask(
            "PUT",
            &format!("/v1/strategies/hyperliquid/acct/client-ids/{cid}"),
            "operator",
            Some(json!({"strategy": "trend"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    // `trend` buys 1 at 90,000 twenty days ago and sells half at 95,000
    // (2,500 realised); it is reset ten days ago at 100,000; it sells 0.25 at
    // 98,000 two days ago: -500 from the start, 2,000 by its first entry.
    let broker = &rig._broker;
    let t = now();
    for (at, order, side, size, price) in [
        (t - 20 * DAY, "601", "bid", "1", "90000"),
        (t - 20 * DAY + 1, "602", "ask", "0.5", "95000"),
        (t - 2 * DAY, "603", "ask", "0.25", "98000"),
    ] {
        ledger(broker, at, real_order(order, Some(cid))).await;
        ledger(broker, at, real_fill(order, side, size, price)).await;
    }
    ledger(broker, t, btc_held("0.25")).await;
    let path = "/v1/strategies/hyperliquid/acct";
    let all = rig
        .until(path, "watcher", |s, b| {
            s == StatusCode::OK && strategy(b, "trend").is_some()
        })
        .await;
    assert_eq!(
        strategy(&all, "trend").unwrap()["realised"],
        "4500",
        "{all}"
    );
    assert_eq!(strategy(&all, "trend").unwrap()["pnl_from"], Value::Null);

    let start = t - 10 * DAY;
    let put = |body: Value, client: &'static str| {
        let rig = &rig;
        async move {
            rig.ask(
                "PUT",
                "/v1/strategies/hyperliquid/acct/trend/pnl-from",
                client,
                Some(body),
            )
            .await
        }
    };
    // The watcher reads, and is refused the write.
    assert_eq!(
        put(json!({"at": start}), "watcher").await.0,
        StatusCode::FORBIDDEN
    );
    // With no tape here, no price ten days ago: refused, naming BTC.
    let (status, body) = put(json!({"at": start}), "operator").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body["error"].as_str().unwrap().contains("BTC"), "{body}");
    let (status, _) = put(json!({"at": t + DAY}), "operator").await;
    assert_eq!(
        status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "a start in the future"
    );
    let (status, _) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/nobody-here/pnl-from",
            "operator",
            Some(json!({"at": start})),
        )
        .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, body) = put(json!({"at": start, "marks": {"BTC": "100000"}}), "operator").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        (
            &body["pnl_from"],
            &body["marks"]["BTC"],
            &body["sources"]["BTC"]
        ),
        (&json!(start), &json!("100000"), &json!("given")),
        "{body}"
    );
    let reset = rig
        .until(path, "watcher", |_, b| {
            strategy(b, "trend").is_some_and(|s| s["pnl_from"] == json!(start))
        })
        .await;
    assert_eq!(
        strategy(&reset, "trend").unwrap()["realised"],
        "-500",
        "{reset}"
    );
    let week = rig
        .ask("GET", &format!("{path}?period=7d"), "watcher", None)
        .await
        .1;
    assert_eq!(
        strategy(&week, "trend").unwrap()["realised"],
        "-500",
        "{week}"
    );
    let month = rig
        .ask("GET", &format!("{path}?period=30d"), "watcher", None)
        .await
        .1;
    assert_eq!(
        strategy(&month, "trend").unwrap()["realised"],
        "-500",
        "a period that began before the start begins at it: {month}"
    );
    let drill = rig
        .ask("GET", &format!("{path}/trend"), "watcher", None)
        .await
        .1;
    assert_eq!(drill["pnl_from"], json!(start), "{drill}");
    assert_eq!(drill["instruments"][0]["entry"], "100000", "{drill}");
    let lifetime = rig
        .ask("GET", &format!("{path}?lifetime=true"), "watcher", None)
        .await
        .1;
    assert_eq!(lifetime["lifetime"], true);
    assert_eq!(
        strategy(&lifetime, "trend").unwrap()["realised"],
        "4500",
        "{lifetime}"
    );
    assert_eq!(
        strategy(&lifetime, "trend").unwrap()["pnl_from"],
        Value::Null
    );
    for period in ["3h", "6h"] {
        let (status, _) = rig
            .ask("GET", &format!("{path}?period={period}"), "watcher", None)
            .await;
        assert_eq!(status, StatusCode::OK, "{period}");
    }

    // mcp is granted a PnL start, and no other strategy write.
    let (status, _) = rig
        .ask(
            "POST",
            "/v1/strategies/hyperliquid/acct/rename",
            "mcp",
            Some(json!({"from": "trend", "to": "other"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // Cleared by mcp, kept with its history: the whole history again.
    let (status, body) = rig
        .ask(
            "DELETE",
            "/v1/strategies/hyperliquid/acct/trend/pnl-from",
            "mcp",
            None,
        )
        .await;
    assert_eq!(
        (status, &body["cleared"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
    rig.until(path, "watcher", |_, b| {
        strategy(b, "trend").is_some_and(|s| s["realised"] == "4500")
    })
    .await;
    let history = rig
        .ask(
            "GET",
            &format!("{path}/trend/pnl-from/history"),
            "watcher",
            None,
        )
        .await
        .1;
    let changes = history["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{history}");
    assert_eq!(
        (&changes[0]["at"], &changes[0]["by"]),
        (&json!(start), &json!("operator"))
    );
    assert_eq!(
        (&changes[1]["at"], &changes[1]["before"], &changes[1]["by"]),
        (&Value::Null, &json!(start), &json!("mcp"))
    );
}

// ---- consolidate-valuation --------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn a_derive_perpetual_is_stated_under_its_underlying_as_the_books_risk_names_it() {
    let rig = rig().await;
    let broker = &rig._broker;
    // The capture's BTC mark: the factor's price.
    let mark: galata_wire::Mark = serde_json::from_value(json!({"mark": "90000"})).unwrap();
    capture(broker, vec![Event::Mark(mark)]).await;
    // A Derive subaccount long 0.5 BTC-PERP, its delta per contract 1.
    let js = async_nats::jetstream::new(connect(broker, TEST_LEDGER).await);
    let t = now();
    let on = |event: Event| {
        Envelope::for_account(
            Venue::new("derive-xyz").unwrap(),
            galata_wire::Account::new("acct_s1").unwrap(),
            Some(t),
            t,
            event,
        )
    };
    let fill: galata_wire::Fill = serde_json::from_value(json!({
        "market": "BTC-PERP", "side": "bid", "price": "90000", "size": "0.5",
        "fee": "0", "fee_token": "USDC", "order_id": "701", "trade_id": "t701",
    }))
    .unwrap();
    let position: galata_wire::PositionState = serde_json::from_value(json!({
        "instrument": "BTC-PERP", "instrument_type": "perp", "amount": "0.5",
        "delta": "1", "mark_price": "90000",
    }))
    .unwrap();
    let held = Event::StateSet(
        galata_wire::StateSet::of(
            galata_wire::Kind::PositionState,
            vec![Event::PositionState(position)],
        )
        .unwrap(),
    );
    for event in [Event::Fill(fill), held] {
        let envelope = on(event);
        let subject = format!("accounts.derive-xyz.acct_s1.{}", envelope.kind().as_str());
        js.publish(subject, galata_broker::encode(&envelope).unwrap().into())
            .await
            .unwrap()
            .await
            .expect("stored");
    }
    let path = "/v1/strategies/derive-xyz/acct_s1/derive-xyz";
    let body = rig
        .until(path, "watcher", |s, b| {
            s == StatusCode::OK && b["instruments"][0]["exposure"].get("BTC").is_some()
        })
        .await;
    let row = &body["instruments"][0];
    assert_eq!(row["ticker"], "BTC-PERP", "{body}");
    assert_eq!(row["exposure"]["BTC"]["perp"], "45000", "{body}");
    assert!(row["exposure"].get("BTC-PERP").is_none(), "{body}");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_strategy_keeps_the_paper_accounts_own_position_and_realised_pnl() {
    // `position-accounting`: the engine and the drill-down keep positions by
    // the same accounting, so an account all under `trend` is `trend`.
    let rig = rig().await;
    rig.create().await;
    rig.filled("301", json!({"strategy": "trend", "size": "0.05"}))
        .await;
    rig.filled(
        "302",
        json!({"strategy": "trend", "side": "sell", "size": "0.02"}),
    )
    .await;
    let now = rig
        .until("/v1/accounts/paper/alpha/now", "operator", |_, b| {
            b["kinds"]["positions"]["rows"]
                .as_array()
                .is_some_and(|r| r.iter().any(|p| p["size"] == "0.03"))
        })
        .await;
    let engine = now["kinds"]["positions"]["rows"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["ticker"] == "BTC")
        .unwrap()
        .clone();
    let day = 86_400_000_000;
    let fills = rig
        .ask(
            "GET",
            &format!(
                "/v1/accounts/paper/alpha/fills?from={}&to={}",
                now_micros() - day,
                now_micros() + day
            ),
            "operator",
            None,
        )
        .await
        .1;
    let engine_realised: Num = fills["rows"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|f| f["closed_pnl"].as_str().map(n))
        .sum();
    let trend = rig
        .until("/v1/strategies/paper/alpha/trend", "operator", |s, b| {
            s == StatusCode::OK && b["instruments"][0]["size"] == "0.03"
        })
        .await;
    let btc = &trend["instruments"][0];
    assert_eq!(
        n(btc["size"].as_str().unwrap()),
        n(engine["size"].as_str().unwrap())
    );
    assert_eq!(
        n(btc["entry"].as_str().unwrap()),
        n(engine["entry_price"].as_str().unwrap()),
        "{btc} {engine}"
    );
    assert_eq!(
        n(btc["realised"].as_str().unwrap()),
        engine_realised,
        "{btc}"
    );
    assert!(
        !engine_realised.is_zero(),
        "the sell closed part of the position"
    );
}

fn now_micros() -> i64 {
    galata_markets::now_micros()
}

// ---- add-hyperliquid-algo-execution ------------------------------------------------

fn algo_fill(order: &str, side: &str, direction: &str, size: &str, price: &str) -> Event {
    Event::Fill(
        serde_json::from_value(json!({
            "market": "BTC", "side": side, "price": price, "size": size,
            "direction": direction, "fee": "1.5", "fee_token": "USDC",
            "order_id": order, "trade_id": format!("t{order}"),
        }))
        .unwrap(),
    )
}

/// One kept change creating an algo's record with its number, as
/// galata-markets keeps it.
async fn kept(rig: &Rig, name: &str, number: u16, strategy: &str, at: i64) {
    let change = json!({
        "name": name, "action": "create", "before": null,
        "after": {"name": name, "strategy": strategy, "venue": "hyperliquid",
                  "alias": "acct", "number": number},
        "by": "operator", "at": at,
    });
    async_nats::jetstream::new(rig.markets.bus.clone().unwrap())
        .publish(
            galata_broker::streams::algo_changes_subject(name),
            serde_json::to_vec(&change).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("kept");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_algos_on_one_coin_each_hold_their_own_book_and_their_orders_never_move() {
    use galata_wire::algo_id::AlgoId;
    const DAY: i64 = 86_400_000_000;
    let rig = rig().await;
    let t = now();
    kept(&rig, "a1", 7, "s1", t - 10 * DAY).await;
    kept(&rig, "a2", 8, "s2", t - 10 * DAY).await;
    let mut record = galata_markets::algos::Record {
        strategy: "s1".into(),
        venue: "hyperliquid".into(),
        alias: "acct".into(),
        number: Some(7),
        limits: None,
        token_sha256: galata_markets::algos::digest(b"t1"),
        scope: Vec::new(),
        enabled: false,
        paused: false,
        params: Default::default(),
        changed_by: "operator".into(),
        changed_at: t - 10 * DAY,
    };
    rig.markets.algos.take("a1", Some(record.clone()));
    record.strategy = "s2".into();
    record.number = Some(8);
    record.token_sha256 = galata_markets::algos::digest(b"t2");
    rig.markets.algos.take("a2", Some(record));

    let run = u32::try_from((t - 5 * DAY) / 1_000_000).unwrap();
    let cid = |number: u16, seq: u64| AlgoId { number, run, seq }.to_cloid();
    let broker = &rig._broker;
    // s1 buys 2 at 90,000 and sells 1 at 92,000 (2,000 realised); s2 sells
    // 1.5 at 91,000. The account nets to -0.5.
    ledger(broker, t - 4 * DAY, real_order("601", Some(&cid(7, 1)))).await;
    ledger(
        broker,
        t - 4 * DAY,
        algo_fill("601", "bid", "Open Long", "2", "90000"),
    )
    .await;
    ledger(broker, t - 3 * DAY, real_order("602", Some(&cid(8, 1)))).await;
    ledger(
        broker,
        t - 3 * DAY,
        algo_fill("602", "ask", "Open Short", "1.5", "91000"),
    )
    .await;
    ledger(broker, t - 2 * DAY, real_order("603", Some(&cid(7, 2)))).await;
    ledger(
        broker,
        t - 2 * DAY,
        algo_fill("603", "ask", "Close Long", "1", "92000"),
    )
    .await;
    ledger(broker, t, btc_held("-0.5")).await;

    let all = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |s, b| {
            s == StatusCode::OK && strategy(b, "s2").is_some()
        })
        .await;
    assert_eq!(strategy(&all, "s1").unwrap()["realised"], "2000", "{all}");
    assert_eq!(strategy(&all, "s2").unwrap()["realised"], "0", "{all}");
    // Each pays its own fills' fees: s1 two fills, s2 one.
    assert_eq!(strategy(&all, "s1").unwrap()["fees"], "3", "{all}");
    assert_eq!(strategy(&all, "s2").unwrap()["fees"], "1.5", "{all}");
    assert!(
        strategy(&all, "hyperliquid").is_none(),
        "no order is unattributed: {all}"
    );
    assert!(
        strategy(&all, "opening").is_none(),
        "the fills explain the account: {all}"
    );

    // An algo's order, by id or by client id, is never moved; nor is anything
    // moved to or from an algo's strategy.
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/orders/601",
            "operator",
            Some(json!({"strategy": "manual"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("a1's order"),
        "{body}"
    );
    let (status, body) = rig
        .ask(
            "PUT",
            &format!("/v1/strategies/hyperliquid/acct/client-ids/{}", cid(8, 1)),
            "operator",
            Some(json!({"strategy": "manual"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("a2's order"),
        "{body}"
    );
    let (status, body) = rig
        .ask(
            "POST",
            "/v1/strategies/hyperliquid/acct/rename",
            "operator",
            Some(json!({"from": "s1", "to": "renamed"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body["error"].as_str().unwrap().contains("a1"), "{body}");

    // A deleted algo's old fills still name it.
    async_nats::jetstream::new(rig.markets.bus.clone().unwrap())
        .publish(
            galata_broker::streams::algo_changes_subject("a2"),
            serde_json::to_vec(&json!({
                "name": "a2", "action": "delete",
                "before": {"strategy": "s2", "number": 8}, "after": null,
                "by": "operator", "at": t - DAY,
            }))
            .unwrap()
            .into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    rig.markets.algos.take("a2", None);
    ledger(broker, t + 1, btc_held("-0.5")).await;
    let after = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |s, _| {
            s == StatusCode::OK
        })
        .await;
    assert!(strategy(&after, "s2").is_some(), "{after}");
}

/// `resync-algo-to-venue`: on an algo account, an order no algo placed and
/// an opening holding, in an instrument one algo trades, are that algo's, as
/// galata-exec's strategy window has them.
#[tokio::test(flavor = "multi_thread")]
async fn a_hand_order_and_an_opening_in_an_instrument_one_algo_trades_are_that_algos() {
    use galata_wire::algo_id::AlgoId;
    use std::collections::BTreeMap;
    const DAY: i64 = 86_400_000_000;
    let rig = rig().await;
    let t = now();
    kept(&rig, "a1", 7, "s1", t - 10 * DAY).await;
    kept(&rig, "a2", 8, "s2", t - 10 * DAY).await;
    let btc = galata_markets::algos::ScopeEntry {
        venue: "hyperliquid".into(),
        ticker: "BTC".into(),
        ..Default::default()
    };
    let a1 = galata_markets::algos::Record {
        strategy: "s1".into(),
        venue: "hyperliquid".into(),
        alias: "acct".into(),
        number: Some(7),
        limits: None,
        token_sha256: galata_markets::algos::digest(b"t1"),
        scope: vec![btc.clone()],
        // Disabled: it owns its instrument all the same.
        enabled: false,
        paused: false,
        params: Default::default(),
        changed_by: "operator".into(),
        changed_at: t - 10 * DAY,
    };
    rig.markets.algos.take("a1", Some(a1.clone()));

    let run = u32::try_from((t - 5 * DAY) / 1_000_000).unwrap();
    let cid = AlgoId {
        number: 7,
        run,
        seq: 1,
    }
    .to_cloid();
    let broker = &rig._broker;
    // galata-exec's window over the same fills, BTC owned by s1: what the
    // drill-down must agree with.
    let mut window = galata_exec::window::Window::adopting(60_000);
    window.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
    let of = galata_exec::window::strategy_by_number(&BTreeMap::from([("s1".to_string(), 7)]));
    let mut exec_takes = |order: &str, cloid: Option<&str>, side, size: &str, price: &str| {
        window.take(
            galata_exec::window::FillIn {
                coin: "BTC".into(),
                side,
                size: size.parse().unwrap(),
                price: price.parse().unwrap(),
                order_id: order.into(),
                cloid: cloid.map(str::to_string),
                trade_id: format!("t{order}"),
                time_ms: 1,
                fee: None,
            },
            &of,
        );
        window
            .positions("s1")
            .first()
            .map(|p| (p.size.to_string(), p.entry_price.to_string()))
    };

    // s1 buys 2 at 90,000; half is closed by hand at 92,000.
    ledger(broker, t - 4 * DAY, real_order("601", Some(&cid))).await;
    ledger(
        broker,
        t - 4 * DAY,
        algo_fill("601", "bid", "Open Long", "2", "90000"),
    )
    .await;
    ledger(broker, t - 3 * DAY, real_fill("610", "ask", "1", "92000")).await;
    ledger(broker, t - 2 * DAY, btc_held("1")).await;
    exec_takes("601", Some(&cid), galata_wire::Side::Bid, "2", "90000");
    let in_window = exec_takes("610", None, galata_wire::Side::Ask, "1", "92000");
    assert_eq!(in_window, Some(("1".to_string(), "90000".to_string())));
    let half = rig
        .until("/v1/strategies/hyperliquid/acct/s1", "watcher", |s, b| {
            s == StatusCode::OK && b["instruments"][0]["size"] == "1"
        })
        .await;
    assert_eq!(
        half["instruments"][0]["entry"], "90000",
        "the drill-down holds what the window holds: {half}"
    );

    // The rest is closed by hand at 93,000: both are flat.
    ledger(broker, t - DAY, real_fill("611", "ask", "1", "93000")).await;
    ledger(broker, t, btc_held("0")).await;
    assert_eq!(
        exec_takes("611", None, galata_wire::Side::Ask, "1", "93000"),
        None
    );
    let all = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |s, b| {
            s == StatusCode::OK && strategy(b, "s1").is_some_and(|s1| s1["realised"] == "5000")
        })
        .await;
    assert!(
        strategy(&all, "hyperliquid").is_none(),
        "the hand close is s1's, not the venue's name: {all}"
    );
    assert!(strategy(&all, "opening").is_none(), "{all}");
    assert_eq!(
        strategy(&all, "s1").unwrap()["exposure"],
        json!({}),
        "flat, as the venue is: {all}"
    );

    // It is moved no more than an algo's own order is.
    for (method, path, body) in [
        (
            "PUT",
            "/v1/strategies/hyperliquid/acct/orders/610",
            json!({"strategy": "manual"}),
        ),
        (
            "POST",
            "/v1/strategies/hyperliquid/acct/move",
            json!({"strategy": "manual", "order_ids": ["610"]}),
        ),
    ] {
        let (status, body) = rig.ask(method, path, "operator", Some(body)).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert!(
            body["error"].as_str().unwrap().contains("a1's order"),
            "{body}"
        );
    }

    // What the venue holds that no fill explains is s1's too, and stays.
    ledger(broker, t + 1, btc_held("0.5")).await;
    let held = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |s, b| {
            s == StatusCode::OK && strategy(b, "s1").is_some_and(|s1| s1["exposure"] != json!({}))
        })
        .await;
    assert!(strategy(&held, "opening").is_none(), "{held}");
    assert!(strategy(&held, "hyperliquid").is_none(), "{held}");
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/openings/BTC",
            "operator",
            Some(json!({"strategy": "manual"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("a1's instrument"),
        "{body}"
    );

    // A second algo takes BTC into its scope: owned by none, and the same
    // fills are attributed as they were before this rule.
    let mut a2 = a1;
    a2.strategy = "s2".into();
    a2.number = Some(8);
    a2.token_sha256 = galata_markets::algos::digest(b"t2");
    rig.markets.algos.take("a2", Some(a2));
    let shared = rig
        .until("/v1/strategies/hyperliquid/acct", "watcher", |s, b| {
            s == StatusCode::OK && strategy(b, "hyperliquid").is_some()
        })
        .await;
    assert!(strategy(&shared, "opening").is_some(), "{shared}");
    let (status, body) = rig
        .ask(
            "PUT",
            "/v1/strategies/hyperliquid/acct/orders/610",
            "operator",
            Some(json!({"strategy": "manual"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

fn btc_held_at(size: &str, mark: &str) -> Event {
    let position: galata_wire::Position =
        serde_json::from_value(json!({"ticker": "BTC", "size": size, "mark": mark})).unwrap();
    Event::StateSet(
        galata_wire::StateSet::of(
            galata_wire::Kind::Positions,
            vec![Event::Position(position)],
        )
        .unwrap(),
    )
}

/// `rolling-pnl`: a real account's positions marked to market over 3h, 6h
/// and 1d, summed into the account and the book; a position held at a
/// window's start with no candle then is left out of every total, named.
#[tokio::test(flavor = "multi_thread")]
async fn rolling_pnl_is_marked_to_market_and_a_position_with_no_start_mark_is_left_out() {
    const MINUTE: i64 = 60_000_000;
    let rig = rig().await;
    let broker = &rig._broker;
    let t = now();
    // Bought 1 BTC at 100,000 an hour ago, sold 0.5 at 101,000 half an hour
    // ago: 500 realised, 0.5 held, marked 102,000 now (1,000 unrealised).
    ledger(broker, t - 60 * MINUTE, real_order("601", None)).await;
    ledger(
        broker,
        t - 60 * MINUTE,
        real_fill("601", "bid", "1", "100000"),
    )
    .await;
    ledger(broker, t - 30 * MINUTE, real_order("602", None)).await;
    ledger(
        broker,
        t - 30 * MINUTE,
        real_fill("602", "ask", "0.5", "101000"),
    )
    .await;
    ledger(broker, t - MINUTE, btc_held_at("0.5", "102000")).await;

    let rolling = rig
        .until("/v1/pnl/rolling", "operator", |s, b| {
            s == StatusCode::OK
                && b["accounts"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|a| a["alias"] == "acct"))
                && b["book"]["3h"]["pnl"] == "1500"
        })
        .await;
    for window in ["3h", "6h", "1d"] {
        assert_eq!(
            rolling["book"][window]["pnl"], "1500",
            "{window}: {rolling}"
        );
        assert_eq!(rolling["book"][window]["left_out"], json!([]), "{rolling}");
        let to = rolling["book"][window]["to_micros"].as_i64().unwrap();
        let from = rolling["book"][window]["from_micros"].as_i64().unwrap();
        assert!(to >= t && from < t - 60 * MINUTE, "{window}: {rolling}");
    }
    let acct = rolling["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["alias"] == "acct")
        .unwrap();
    assert_eq!(acct["positions"][0]["ticker"], "BTC", "{acct}");
    assert_eq!(acct["positions"][0]["pnl"]["3h"], "1500", "{acct}");

    // A buy two days ago: BTC was held at every window's start, and no
    // candle says what it was worth then, so it is left out, named.
    ledger(broker, t - 2 * 1440 * MINUTE, real_order("600", None)).await;
    ledger(
        broker,
        t - 2 * 1440 * MINUTE,
        real_fill("600", "bid", "0.2", "90000"),
    )
    .await;
    let rolling = rig
        .until("/v1/pnl/rolling", "operator", |s, b| {
            s == StatusCode::OK && b["book"]["3h"]["left_out"] != json!([])
        })
        .await;
    assert_eq!(rolling["book"]["3h"]["pnl"], "0", "{rolling}");
    assert!(
        rolling["book"]["3h"]["left_out"][0]
            .as_str()
            .unwrap()
            .contains("BTC"),
        "{rolling}"
    );
    let acct = rolling["accounts"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["alias"] == "acct")
        .unwrap();
    assert!(
        acct["positions"][0]["missing"]["3h"]
            .as_str()
            .unwrap()
            .contains("start"),
        "{acct}"
    );

    // Account data only.
    let (status, _) = rig.ask("GET", "/v1/pnl/rolling", "watcher", None).await;
    assert_eq!(status, StatusCode::OK, "the watcher holds account data");
}

// ---- add-normalized-trade-model ----------------------------------------------------

/// A fill with one field changed, or left out where null.
fn fill_with(order: &str, side: &str, changed: Value) -> Event {
    let mut fill = json!({
        "market": "BTC", "side": side, "price": "100000", "size": "1", "fee": "2",
        "fee_token": "USDC", "order_id": order, "trade_id": format!("t{order}"),
    });
    for (k, v) in changed.as_object().unwrap() {
        fill[k] = v.clone();
    }
    Event::Fill(serde_json::from_value(fill).unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_accounts_bookings_are_compared_with_todays_fold_and_a_seeded_difference_is_named() {
    let mut rig = rig().await;
    rig.incomplete = true;
    let broker = &rig._broker;
    let path = "/v1/strategies/hyperliquid/acct/bookings";
    let served = if on_bookings() { "bookings" } else { "today" };
    let t = now();
    ledger(broker, t - 9, fill_with("801", "bid", json!({}))).await;
    ledger(broker, t - 8, btc_held("1")).await;
    let same = rig
        .until(path, "watcher", |s, b| {
            s == StatusCode::OK && b["bookings"] == 1 && b["differences"] == json!([])
        })
        .await;
    assert_eq!(same["serving"], served, "{same}");
    assert_eq!(same["totals"]["today"], same["totals"]["bookings"]);
    assert_eq!(same["totals"]["bookings"]["fees"], "2", "{same}");

    // Seeded: a fee the venue did not state, nothing today and unknown here.
    let closing = json!({"fee": null, "price": "101000"});
    ledger(broker, t - 7, fill_with("802", "ask", closing)).await;
    ledger(broker, t - 6, btc_held("0")).await;
    let differs = rig
        .until(path, "watcher", |_, b| {
            b["bookings"] == 2 && b["openings_unknown"] == json!([])
        })
        .await;
    let fees = differs["differences"]
        .as_array()
        .unwrap()
        .iter()
        .find(|d| d["part"] == "fees")
        .unwrap();
    assert_eq!(fees["ticker"], "BTC", "{differs}");
    assert_eq!(
        (&fees["today"], &fees["bookings"]),
        (&json!("2"), &Value::Null)
    );
    assert_eq!(fees["causes"], json!(["fee_not_stated"]), "{differs}");
    assert_eq!(differs["unexplained"], 0, "{differs}");
    assert_eq!(differs["totals"]["bookings"]["realised"], "1000");

    // A market nothing describes is not booked: the account keeps today's.
    let unlisted = json!({"market": "NEWCOIN"});
    ledger(broker, t - 5, fill_with("803", "bid", unlisted)).await;
    let kept = rig
        .until(path, "watcher", |_, b| b["unconverted"][0]["count"] == 1)
        .await;
    assert_eq!(kept["serving"], "today", "{kept}");
    assert_eq!(kept["switched"], on_bookings());
    assert_eq!(kept["unconverted"][0]["market"], "NEWCOIN", "{kept}");
    assert!(kept["unexplained"].as_u64().unwrap() > 0, "{kept}");
}
