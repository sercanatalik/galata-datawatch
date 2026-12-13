//! **Paper trading end to end** (`add-paper-trading`, task 5.1): a broker,
//! the market data three captures would publish, galata-paper and
//! galata-markets, with an operator placing orders through galata-markets and
//! reading the account back as any account is read.
//!
//! ```text
//!   recorded Hyperliquid BTC (tests/fixtures/paper_e2e) ─┐
//!   a Derive put and Robinhood Crypto ETH (synthetic) ───┼─> MARKETS ─> galata-paper
//!   operator ─POST─> galata-markets ─> PAPER_ORDERS ─────────────────────┘   │
//!   operator <─GET/SSE─ galata-markets <─ ACCOUNTS <────────────────────────┘
//! ```
//!
//! **The Hyperliquid data is recorded**: ten minutes of BTC from the tape of
//! 2026-11-19, the last day this deployment captured the venue's public
//! trades, with today's instrument terms. Its times are moved to now, keeping
//! their spacing: the first eight minutes before the orders, the last two
//! after, so a resting limit meets the trades that went through its price.
//! **The Derive and Robinhood Crypto data is synthetic**: this deployment
//! captures neither, and nothing of theirs is recorded with quotes.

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
use galata_wire::{
    Envelope, Event, Funding, Instrument, Mark, Num, Quote, Side, Ticker, Trade, Venue,
};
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

const SECOND: i64 = 1_000_000;

fn now() -> i64 {
    galata_markets::now_micros()
}

fn n(v: &Value) -> Num {
    Num::from_str(v.as_str().unwrap_or("0")).unwrap()
}

fn on(n: Option<&Value>) -> Option<Num> {
    n.and_then(Value::as_str)
        .and_then(|s| Num::from_str(s).ok())
}

fn envelope(venue: &str, ticker: &str, recv: i64, event: Event) -> Envelope {
    Envelope::new(
        Venue::new(venue).unwrap(),
        Ticker::new(ticker).unwrap(),
        Some(recv),
        recv,
        event,
    )
}

fn instrument_of(row: &Value) -> Instrument {
    Instrument {
        tick_size: n(&row["tick_size"]),
        lot_size: n(&row["lot_size"]),
        min_size: n(&row["min_size"]),
        contract_type: row["contract_type"].as_str().unwrap().into(),
        base: row["base"].as_str().unwrap().into(),
        quote: row["quote"].as_str().unwrap().into(),
        hours: row["hours"].as_str().unwrap().into(),
        active: true,
        venue_index: None,
        ui_multiplier: None,
        observed_at: 0,
        strike: None,
        expiry_micros: None,
        right: None,
        venue_symbol: row["venue_symbol"].as_str().map(str::to_string),
        dex: None,
        price_figures: row["price_figures"].as_u64().map(|f| f as u8),
        min_notional: on(row.get("min_notional")),
        max_leverage: row["max_leverage"].as_u64().map(|l| l as u32),
        isolated_only: None,
        asset_class: None,
        asset_class_source: None,
    }
}

/// The recorded slice as envelopes, before and after its split, its times
/// moved: the first part to end just before `before_end`, the second to start
/// at `after_start`.
fn recorded(fixture: &Value, before_end: i64, after_start: i64) -> (Vec<Envelope>, Vec<Envelope>) {
    let split = fixture["split_recv_micros"].as_i64().unwrap();
    let first_recv = fixture["quotes"][0]["recv_micros"].as_i64().unwrap();
    let moved = |recv: i64| {
        if recv < split {
            recv - split + before_end
        } else {
            recv - split + after_start
        }
    };
    let mut all: Vec<Envelope> = vec![envelope(
        "hyperliquid",
        "BTC",
        moved(first_recv),
        Event::Instrument(instrument_of(&fixture["instrument"])),
    )];
    for q in fixture["quotes"].as_array().unwrap() {
        all.push(envelope(
            "hyperliquid",
            "BTC",
            moved(q["recv_micros"].as_i64().unwrap()),
            Event::Quote(Quote {
                bid_px: on(q.get("bid_px")),
                ask_px: on(q.get("ask_px")),
                bid_sz: on(q.get("bid_sz")),
                ask_sz: on(q.get("ask_sz")),
                bid_spread: None,
                ask_spread: None,
            }),
        ));
    }
    for t in fixture["trades"].as_array().unwrap() {
        all.push(envelope(
            "hyperliquid",
            "BTC",
            moved(t["recv_micros"].as_i64().unwrap()),
            Event::Trade(Trade {
                price: n(&t["price"]),
                size: n(&t["size"]),
                aggressor: if t["aggressor"] == "ask" {
                    Side::Ask
                } else {
                    Side::Bid
                },
                trade_id: None,
            }),
        ));
    }
    for m in fixture["marks"].as_array().unwrap() {
        all.push(envelope(
            "hyperliquid",
            "BTC",
            moved(m["recv_micros"].as_i64().unwrap()),
            Event::Mark(Mark {
                mark: on(m.get("mark")),
                index: on(m.get("index")),
                oracle: on(m.get("oracle")),
                open_interest: on(m.get("open_interest")),
                mid: on(m.get("mid")),
                premium: on(m.get("premium")),
            }),
        ));
    }
    for f in fixture["funding"].as_array().unwrap() {
        all.push(envelope(
            "hyperliquid",
            "BTC",
            moved(f["recv_micros"].as_i64().unwrap()),
            Event::Funding(Funding {
                rate: n(&f["rate"]),
                next_micros: None,
                premium: None,
            }),
        ));
    }
    all.sort_by_key(|e| e.recv_micros);
    all.into_iter().partition(|e| e.recv_micros < after_start)
}

/// A Derive put and its underlying's index, and Robinhood Crypto ETH:
/// synthetic, received at `at`.
fn synthetic(at: i64) -> Vec<(&'static str, Envelope)> {
    let d = |s: &str| Num::from_str(s).unwrap();
    let put = "BTC-20261225-60000-P";
    let quote = |bid: &str, ask: &str, size: &str| {
        Event::Quote(Quote {
            bid_px: Some(d(bid)),
            ask_px: Some(d(ask)),
            bid_sz: Some(d(size)),
            ask_sz: Some(d(size)),
            bid_spread: None,
            ask_spread: None,
        })
    };
    let mark = |mark: &str, index: Option<&str>| {
        Event::Mark(Mark {
            mark: Some(d(mark)),
            index: index.map(d),
            oracle: None,
            open_interest: None,
            mid: None,
            premium: None,
        })
    };
    vec![
        (
            "datawatch-derive-xyz",
            envelope(
                "derive-xyz",
                put,
                at,
                Event::Instrument(Instrument {
                    tick_size: d("0.1"),
                    lot_size: d("0.01"),
                    min_size: d("0.01"),
                    contract_type: "option".into(),
                    base: "BTC".into(),
                    quote: "USDC".into(),
                    hours: "continuous".into(),
                    active: true,
                    venue_index: None,
                    ui_multiplier: None,
                    observed_at: 0,
                    strike: Some(d("60000")),
                    // 2026-12-25 08:00 UTC.
                    expiry_micros: Some(1_798_185_600_000_000),
                    right: Some("put".into()),
                    venue_symbol: Some(put.into()),
                    dex: None,
                    price_figures: None,
                    min_notional: None,
                    max_leverage: None,
                    isolated_only: None,
                    asset_class: None,
                    asset_class_source: None,
                }),
            ),
        ),
        (
            "datawatch-derive-xyz",
            envelope("derive-xyz", put, at + 1, quote("1000", "1010", "10")),
        ),
        (
            "datawatch-derive-xyz",
            envelope("derive-xyz", put, at + 2, mark("1005", Some("62800"))),
        ),
        (
            "datawatch-derive-xyz",
            envelope(
                "derive-xyz",
                "BTC-USD",
                at + 3,
                mark("62800", Some("62800")),
            ),
        ),
        (
            "datawatch-rh-crypto",
            envelope("rh-crypto", "ETH", at + 4, quote("2999", "3001", "100")),
        ),
    ]
}

async fn publish(broker: &Broker, identity: &str, envelopes: &[Envelope]) {
    let client = connect(broker, identity).await;
    for e in envelopes {
        let subject = Subject::of(e).unwrap();
        client
            .publish(
                subject.as_str().to_string(),
                galata_broker::encode(e).unwrap().into(),
            )
            .await
            .unwrap();
    }
    client.flush().await.unwrap();
}

struct Ask(Router);

impl Ask {
    async fn call(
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
            .0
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

    async fn until(&self, path: &str, ok: impl Fn(&Value) -> bool) -> Value {
        for _ in 0..150 {
            let (status, body) = self.call("GET", path, "operator", None).await;
            if status == StatusCode::OK && ok(&body) {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (status, body) = self.call("GET", path, "operator", None).await;
        panic!("{path} never answered as expected: {status} {body}");
    }

    async fn place(&self, body: Value) -> Value {
        let (status, answer) = self
            .call(
                "POST",
                "/v1/paper/accounts/e2e/orders",
                "operator",
                Some(body),
            )
            .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{answer}");
        answer
    }

    async fn order(&self, id: &str, status: &str) -> Value {
        self.until(&format!("/v1/paper/accounts/e2e/orders/{id}"), |o| {
            o["status"] == status
        })
        .await
    }
}

fn rows<'a>(now: &'a Value, kind: &str) -> &'a [Value] {
    now["kinds"][kind]["rows"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(&[])
}

#[tokio::test(flavor = "multi_thread")]
async fn paper_trading_end_to_end_on_recorded_market_data() {
    let fixture: Value =
        serde_json::from_str(include_str!("fixtures/paper_e2e/hyperliquid_btc.json")).unwrap();
    let limit = fixture["limit_price"].as_str().unwrap().to_string();

    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;

    // The first eight minutes of the recording, ending a second ago, and the
    // synthetic venues' state.
    let placed_at = now();
    let after_start = placed_at + 30 * SECOND;
    let (before, after) = recorded(&fixture, placed_at - SECOND, after_start);
    publish(&broker, "datawatch-hyperliquid", &before).await;
    for (identity, e) in synthetic(placed_at - SECOND) {
        publish(&broker, identity, std::slice::from_ref(&e)).await;
    }

    let dir = tempfile::tempdir().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let service = tokio::spawn(run(
        Settings {
            broker_url: broker.url(),
            password: support::password("paper"),
            root: dir.path().join("paper"),
            tape: dir.path().join("paper-tape"),
            status: Some(dir.path().to_path_buf()),
            config: Config {
                fees: galata_paper::fees::schedule(),
                ..Config::default()
            },
            checkpoint_micros: 600 * SECOND,
            projection_every: Duration::from_secs(1),
        },
        async {
            let _ = stopped.await;
        },
    ));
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
    markets.paper_tape = Some(dir.path().join("paper-tape"));
    let ask = Ask(app(
        Tokens::from_source(&Stand).unwrap(),
        routes(Arc::new(markets)),
    ));

    // ---- the account -----------------------------------------------------
    let (status, created) = ask
        .call(
            "POST",
            "/v1/paper/accounts",
            "operator",
            Some(json!({"alias": "e2e", "cash": "100000"})),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    ask.until("/v1/accounts", |l| {
        l["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["alias"] == "e2e" && a["epoch"] == 1)
    })
    .await;

    // ---- four orders on three venues ------------------------------------
    let btc_market = json!({"client_order_id": "btc-market", "venue": "hyperliquid",
        "ticker": "BTC", "side": "buy", "size": "0.01", "type": "market"});
    let btc_limit = json!({"client_order_id": "btc-limit", "venue": "hyperliquid",
        "ticker": "BTC", "side": "buy", "size": "0.01", "type": "limit",
        "limit_price": limit, "strategy": "dip-buyer"});
    let put = json!({"client_order_id": "put", "venue": "derive-xyz",
        "ticker": "BTC-20261225-60000-P", "side": "buy", "size": "1", "type": "market"});
    let eth = json!({"client_order_id": "eth", "venue": "rh-crypto",
        "ticker": "ETH", "side": "buy", "size": "1", "type": "market"});
    for body in [btc_market, btc_limit, put, eth] {
        ask.place(body).await;
    }
    let filled = ask.order("btc-market", "filled").await;
    let recorded_ask = fixture["quotes"]
        .as_array()
        .unwrap()
        .iter()
        .rfind(|q| {
            q["recv_micros"].as_i64().unwrap() < fixture["split_recv_micros"].as_i64().unwrap()
        })
        .unwrap()["ask_px"]
        .clone();
    assert_eq!(
        Num::from_str(filled["average_price"].as_str().unwrap()).unwrap(),
        n(&recorded_ask),
        "a market order fills at the recorded ask"
    );
    let resting = ask.order("btc-limit", "open").await;
    assert_eq!(resting["strategy"], "dip-buyer");
    let put = ask.order("put", "filled").await;
    assert_eq!(put["average_price"], "1010");
    assert_eq!(
        put["strategy"], "derive-xyz",
        "an omitted strategy is the venue's name"
    );
    let eth = ask.order("eth", "filled").await;
    assert_eq!(eth["average_price"], "3001");

    // ---- the last two minutes: trades through the limit -------------------
    let wait = (after_start - now()).max(0);
    tokio::time::sleep(Duration::from_micros(wait as u64)).await;
    publish(&broker, "datawatch-hyperliquid", &after).await;
    let limit_filled = ask.order("btc-limit", "filled").await;
    assert_eq!(
        limit_filled["average_price"].as_str().unwrap(),
        limit,
        "filled at its own price"
    );
    let fills = limit_filled["fills"].as_array().unwrap();
    assert!(
        fills.iter().all(|f| f["fill_model"] == "trade_through"),
        "{fills:?}"
    );

    // ---- the account, as galata-markets serves it --------------------------
    let now_answer = ask
        .until("/v1/accounts/paper/e2e/now", |n| {
            // The limit's fill updates BTC after the count is already two:
            // wait for the position the fills made.
            rows(n, "positions").len() == 2
                && rows(n, "positions").iter().any(|p| {
                    p["ticker"] == "BTC"
                        && p["size"].as_str().and_then(|s| Num::from_str(s).ok())
                            == Some(Num::from_str("0.02").unwrap())
                })
        })
        .await;
    let positions = rows(&now_answer, "positions");
    let size_of = |ticker: &str| {
        positions
            .iter()
            .find(|p| p["ticker"] == ticker)
            .map(|p| Num::from_str(p["size"].as_str().unwrap()).unwrap())
    };
    assert_eq!(size_of("BTC"), Some(Num::from_str("0.02").unwrap()));
    assert_eq!(size_of("BTC-20261225-60000-P"), Some(Num::ONE));
    assert!(
        rows(&now_answer, "balances")
            .iter()
            .any(|b| b["asset"] == "ETH")
    );
    let margin = &rows(&now_answer, "margin")[0];
    assert_eq!(margin["margin_model"], "paper-simple-v1");
    assert_eq!(margin["below_maintenance"], false);

    // galata-risk reads it, marked paper, to measure it apart from the real
    // book (`add-strategy-risk`).
    let (_, listed) = ask.call("GET", "/v1/accounts", "risk", None).await;
    assert!(
        listed["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["venue"] == "paper" && a["paper"] == true),
        "risk: {listed}"
    );
    // The watcher too (`add-algo-trade-alerts`): it follows algo accounts.
    let (_, listed) = ask.call("GET", "/v1/accounts", "watcher", None).await;
    assert!(
        listed["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["venue"] == "paper" && a["paper"] == true),
        "watcher: {listed}"
    );

    // ---- the live stream carries the reset --------------------------------
    let live = ask
        .0
        .clone()
        .oneshot(
            Request::get("/v1/accounts/live?accounts=paper/e2e&kinds=ledger_updates")
                .header(
                    "Authorization",
                    format!("Bearer stand-in-{}", token_var("operator")),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(live.status(), StatusCode::OK);
    let mut events = live.into_body();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let (status, reset) = ask
        .call(
            "POST",
            "/v1/paper/accounts/e2e/reset",
            "operator",
            Some(json!({"cash": "50000"})),
        )
        .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{reset}");
    let mut seen = String::new();
    while !seen.contains("paper_epoch") {
        let frame = tokio::time::timeout(Duration::from_secs(10), events.frame())
            .await
            .expect("the live stream carries the reset")
            .unwrap()
            .unwrap();
        if let Some(data) = frame.data_ref() {
            seen.push_str(&String::from_utf8_lossy(data));
        }
    }
    ask.until("/v1/accounts", |l| {
        l["accounts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["alias"] == "e2e" && a["epoch"] == 2)
    })
    .await;
    // The reset's positions and margin are separate messages: wait for both,
    // or a read between them sees the old margin.
    let after_reset = ask
        .until("/v1/accounts/paper/e2e/now", |n| {
            rows(n, "positions").is_empty()
                && rows(n, "margin")
                    .first()
                    .is_some_and(|m| m["account_value"] == "50000")
        })
        .await;
    assert_eq!(rows(&after_reset, "margin")[0]["account_value"], "50000");

    // Its report, for the deployment's health.
    let report: Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("paper.json")).unwrap()).unwrap();
    assert_eq!(report["caught_up"], true);

    let _ = stop.send(());
    service.await.unwrap().expect("galata-paper stops cleanly");
}
