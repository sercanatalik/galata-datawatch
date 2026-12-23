//! The runner end to end (`add-algo-runner`, tasks 6.4, 6.8 and 8.1): a real
//! `nats-server` with the generated table, the real galata-paper, the real
//! galata-markets served on a port, and the runner talking to both as the
//! `algos` identity and `algo:a1`.
//!
//! Every name is a placeholder; prices and sizes are synthetic. galata-markets
//! is started once per test and never restarted.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use galata_algo::{Algo, Book, Ctx, Declared, Instrument, Order, Registry, Scope, Settings};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_ALGOS, GALATA_MARKETS, GALATA_MARKETS_INBOX, Subject,
    streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_markets::access::{Tokens, token_var};
use galata_markets::algos::digest;
use galata_markets::{Markets, service};
use galata_paper::core::Config;
use galata_wire::{Envelope, Event, Instrument as Terms, Kind, Num, Quote, Ticker, Venue};
use serde_json::{Value, json};
use support::{Broker, connect_with};

struct Stand;

impl SecretSource for Stand {
    fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
        Ok(Secret::new(format!("stand-in-{name}")))
    }
}

const TOKEN: &str = "algo-token-a1-0123456789abcdef0123456789abcdef";

fn n(s: &str) -> Num {
    Num::from_str(s).unwrap()
}

fn terms() -> Event {
    Event::Instrument(Terms {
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

struct Rig {
    listings: galata_markets::watchlist::Listings,
    broker: Broker,
    markets: String,
    http: reqwest::Client,
    dir: tempfile::TempDir,
    status: std::path::PathBuf,
    stop: Option<tokio::sync::oneshot::Sender<()>>,
}

impl Drop for Rig {
    fn drop(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
    }
}

async fn rig() -> Rig {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    let dir = tempfile::tempdir().unwrap();
    let status = dir.path().join("status");
    std::fs::create_dir_all(&status).unwrap();
    let settings = galata_paper::run::Settings {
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
    tokio::spawn(galata_paper::run::run(settings, async {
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
    tokio::spawn(galata_markets::algos::follow(
        bus.clone(),
        markets.algos.clone(),
    ));
    // The venues' listings, which a chain's options are checked against.
    tokio::spawn(galata_markets::watchlist::follow_listings(
        bus.clone(),
        markets.listings.clone(),
    ));
    let listings = markets.listings.clone();
    markets.bus = Some(bus);
    let app = service(Tokens::from_source(&Stand).unwrap(), Arc::new(markets));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let rig = Rig {
        broker,
        markets: format!("http://{addr}"),
        http: reqwest::Client::new(),
        dir,
        status,
        stop: Some(stop),
        listings,
    };
    rig.publish(&["BTC"], vec![terms(), quote()]).await;
    rig
}

impl Rig {
    /// Put an instrument's terms on galata-markets' tape, as capture records
    /// them: galata-markets lists it on `/v1/instruments` from it.
    fn state_terms(&self, ticker: &str, lot: &str) {
        let at = galata_markets::now_micros();
        let mut terms = match terms() {
            Event::Instrument(i) => i,
            _ => unreachable!(),
        };
        terms.lot_size = n(lot);
        terms.min_size = n(lot);
        terms.observed_at = at;
        let mut tape = galata_datawatch::tape::Tape::open(self.dir.path().join("tape"));
        tape.take(galata_datawatch::tape::Row {
            stream_seq: 1,
            source_recv_micros: at,
            envelope: Envelope::new(
                Venue::new("hyperliquid").unwrap(),
                Ticker::new(ticker).unwrap(),
                None,
                at,
                Event::Instrument(terms),
            ),
        });
        tape.commit().unwrap();
    }

    async fn publish(&self, tickers: &[&str], events: Vec<Event>) {
        self.publish_on("hyperliquid", tickers, events).await
    }

    /// Publish as `venue`'s capture does.
    async fn publish_on(&self, venue: &str, tickers: &[&str], events: Vec<Event>) {
        let client = connect_with(
            &self.broker,
            &format!("datawatch-{venue}"),
            async_nats::ConnectOptions::new()
                .custom_inbox_prefix(galata_broker::capture_inbox(venue)),
        )
        .await;
        for ticker in tickers {
            for event in &events {
                let at = galata_markets::now_micros();
                let e = Envelope::new(
                    Venue::new(venue).unwrap(),
                    Ticker::new(*ticker).unwrap(),
                    Some(at),
                    at,
                    event.clone(),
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
        }
        client.flush().await.unwrap();
    }

    async fn op(&self, method: reqwest::Method, path: &str, body: Option<Value>) -> (u16, Value) {
        let mut request = self
            .http
            .request(method, format!("{}{path}", self.markets))
            .bearer_auth(format!("stand-in-{}", token_var("operator")));
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.unwrap();
        let status = response.status().as_u16();
        (status, response.json().await.unwrap_or(Value::Null))
    }

    async fn setup(&self) {
        self.setup_in(json!([{"venue": "hyperliquid", "ticker": "BTC"}]))
            .await
    }

    /// Its account, and its record with this scope.
    async fn setup_in(&self, scope: Value) {
        let (status, body) = self
            .op(
                reqwest::Method::POST,
                "/v1/paper/accounts",
                Some(json!({"alias": "p1", "cash": "100000"})),
            )
            .await;
        assert_eq!(status, 201, "{body}");
        for _ in 0..100 {
            let (_, listed) = self.op(reqwest::Method::GET, "/v1/accounts", None).await;
            if listed.to_string().contains("\"p1\"") {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let (status, body) = self
            .op(
                reqwest::Method::PUT,
                "/v1/algos/a1",
                Some(json!({
                    "strategy": "s1",
                    "alias": "p1",
                    "token_sha256": digest(TOKEN.as_bytes()),
                    "scope": scope,
                })),
            )
            .await;
        assert_eq!(status, 201, "{body}");
    }

    async fn switch(&self, on: bool) -> Value {
        let verb = if on { "enable" } else { "disable" };
        let (status, body) = self
            .op(reqwest::Method::POST, &format!("/v1/algos/a1/{verb}"), None)
            .await;
        assert_eq!(status, 200, "{body}");
        body
    }

    fn settings(&self) -> Settings {
        Settings {
            name: "a1".into(),
            markets_url: self.markets.clone(),
            token: TOKEN.into(),
            broker_url: self.broker.url(),
            broker_password: support::password(GALATA_ALGOS),
            status: Some(self.status.clone()),
        }
    }

    fn report(&self) -> Value {
        std::fs::read_to_string(self.status.join("algo-a1.json"))
            .ok()
            .and_then(|t| serde_json::from_str(&t).ok())
            .unwrap_or(Value::Null)
    }

    async fn orders_under(&self, strategy: &str) -> Vec<Value> {
        let (_, now) = self
            .op(reqwest::Method::GET, "/v1/accounts/paper/p1/now", None)
            .await;
        now["kinds"]["orders"]["rows"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .filter(|r| r["strategy"] == strategy)
            .collect()
    }

    /// Each position by what it is, not when it was last published.
    async fn positions(&self) -> Vec<(Value, Value, Value)> {
        let (_, now) = self
            .op(reqwest::Method::GET, "/v1/accounts/paper/p1/now", None)
            .await;
        now["kinds"]["positions"]["rows"]
            .as_array()
            .cloned()
            .unwrap_or_default()
            .into_iter()
            .map(|p| {
                (
                    p["ticker"].clone(),
                    p["size"].clone(),
                    p["entry_price"].clone(),
                )
            })
            .collect()
    }

    async fn market_consumers(&self) -> usize {
        let admin = connect_with(
            &self.broker,
            BUS_ADMIN,
            async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
        )
        .await;
        // The admin may read a stream's info, which counts its consumers.
        let info: Value = serde_json::from_slice(
            &admin
                .request("$JS.API.STREAM.INFO.MARKETS", "".into())
                .await
                .unwrap()
                .payload,
        )
        .unwrap();
        info["state"]["consumer_count"].as_u64().unwrap() as usize
    }
}

/// Wait for `ok`, for up to fifteen seconds.
async fn until<F: std::future::Future<Output = bool>>(what: &str, mut ok: impl FnMut() -> F) {
    for _ in 0..150 {
        if ok().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("never: {what}");
}

/// Start a runner; its stop and its outcome.
fn start(
    registry: Registry,
    settings: Settings,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), String>>,
) {
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(galata_algo::run(registry, settings, async {
        let _ = stopped.await;
    }));
    (stop, handle)
}

/// Records every market ticker it is handed.
struct Watcher {
    seen: Arc<Mutex<Vec<String>>>,
    declare: Vec<&'static str>,
}

impl Algo for Watcher {
    fn declare(&self, scope: &Scope) -> Declared {
        Declared::market(
            scope.instruments().into_iter().chain(
                self.declare
                    .iter()
                    .map(|t| Instrument::new("hyperliquid", t)),
            ),
            [Kind::Quotes],
        )
    }
    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
    fn on_market(&mut self, _ctx: &mut Ctx, envelope: &Envelope) {
        let what = format!(
            "{}{}:{}",
            match envelope.venue().unwrap().as_str() {
                "hyperliquid" => String::new(),
                other => format!("{other}/"),
            },
            envelope.ticker().unwrap().as_str(),
            envelope.kind().as_str()
        );
        self.seen.lock().unwrap().push(what);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_example_algo_receives_its_scopes_quotes_and_sends_no_order() {
    let rig = rig().await;
    rig.publish(&["HYPE"], vec![terms(), quote()]).await;
    rig.setup_in(json!([{"venue": "hyperliquid", "ticker": "HYPE"}]))
        .await;
    rig.switch(true).await;
    let before = rig.market_consumers().await;
    let registry =
        Registry::new().register("a1", || Box::new(galata_algo::example::Quiet::default()));
    let (stop, handle) = start(registry, rig.settings());
    until("the example runs", || async {
        rig.report()["phase"] == "running"
    })
    .await;
    assert_eq!(
        rig.market_consumers().await,
        before + 1,
        "one consumer of the market window"
    );
    // BTC is not in its scope: nothing is handed.
    rig.publish(&["BTC"], vec![quote(), quote()]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        rig.report()["last_market_micros"].is_null(),
        "no BTC quote: {}",
        rig.report()
    );
    rig.publish(&["HYPE"], vec![quote(), quote()]).await;
    until("HYPE quotes received", || async {
        rig.report()["last_market_micros"].is_i64()
    })
    .await;
    assert!(
        rig.report()["last_order"].is_null(),
        "no order sent: {}",
        rig.report()
    );
    // The counter it declared, counted from zero in this run, and whether
    // its record says paused (`add-controlroom-algos`).
    assert!(
        rig.report()["counters"]["quotes"].as_u64() >= Some(1),
        "its quotes are counted: {}",
        rig.report()
    );
    assert_eq!(rig.report()["paused"], false);
    // The param it declared, and the value it runs with: its default, as
    // its record sets none (`add-algo-params`).
    assert_eq!(
        rig.report()["params"]["declared"][0]["name"],
        "log_every",
        "{}",
        rig.report()
    );
    assert_eq!(rig.report()["params"]["in_use"]["log_every"], 1000);
    assert!(rig.orders_under("s1").await.is_empty());
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn five_instruments_are_one_consumer_and_nothing_undeclared_is_handed() {
    let rig = rig().await;
    rig.setup().await;
    rig.switch(true).await;
    let before = rig.market_consumers().await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let watching = seen.clone();
    let registry = Registry::new().register("a1", move || {
        Box::new(Watcher {
            seen: watching.clone(),
            declare: vec!["BTC", "ETH", "SOL", "HYPE", "AVAX"],
        })
    });
    let (stop, handle) = start(registry, rig.settings());
    until("running", || async { rig.report()["phase"] == "running" }).await;
    assert_eq!(
        rig.market_consumers().await,
        before + 1,
        "five instruments, one consumer"
    );
    rig.publish(&["BTC", "DOGE", "SOL"], vec![quote(), terms()])
        .await;
    until("two quotes", || async { seen.lock().unwrap().len() >= 2 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut got = seen.lock().unwrap().clone();
    got.sort();
    assert_eq!(
        got,
        vec!["BTC:quotes", "SOL:quotes"],
        "no DOGE, no instruments kind"
    );
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

/// Buys at the market once, then rests one limit far under it: unless its
/// book says it has already done so.
struct OneLimit {
    done: bool,
}

impl Algo for OneLimit {
    fn declare(&self, _scope: &Scope) -> Declared {
        Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
    }
    fn on_start(&mut self, _ctx: &mut Ctx, book: &Book) {
        self.done = !book.positions().is_empty() || !book.open_orders().is_empty();
    }
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        if self.done {
            return;
        }
        self.done = true;
        ctx.place(Order::market_buy("hyperliquid", "BTC", n("0.05")));
        let mut limit = Order::limit_buy("hyperliquid", "BTC", n("0.05"), n("900"));
        limit.strategy = Some("manual".into());
        ctx.place(limit);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algo_is_enabled_trades_is_disabled_and_restarts_without_placing_again() {
    let rig = rig().await;
    rig.setup().await;
    let registry = || Registry::new().register("a1", || Box::new(OneLimit { done: false }));

    // Created disabled: the runner starts and is handed nothing.
    let (stop, handle) = start(registry(), rig.settings());
    until("a report", || async { rig.report()["phase"] == "disabled" }).await;
    rig.publish(&["BTC"], vec![quote()]).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        rig.report()["last_order"].is_null(),
        "disabled: nothing sent"
    );

    // Enabled, with no restart: it buys, and its limit rests under `s1`,
    // whatever strategy it asked for.
    rig.switch(true).await;
    until("running", || async { rig.report()["phase"] == "running" }).await;
    rig.publish(&["BTC"], vec![quote()]).await;
    until("the limit rests", || async {
        rig.orders_under("s1").await.len() == 1
    })
    .await;
    until("a position", || async { !rig.positions().await.is_empty() }).await;
    let resting = rig.orders_under("s1").await;
    let id = resting[0]["order_id"].as_str().unwrap().to_string();
    assert!(id.starts_with("a1-"), "{id}");
    assert!(
        rig.orders_under("manual").await.is_empty(),
        "never under `manual`"
    );
    let position = rig.positions().await;

    // Disabled: the limit is cancelled by galata-markets, the position kept,
    // and the runner keeps running, handed nothing.
    let disabled = rig.switch(false).await;
    assert_eq!(disabled["cancelled"], 1, "{disabled}");
    until("cancelled", || async {
        rig.orders_under("s1").await.is_empty()
    })
    .await;
    assert_eq!(rig.positions().await, position, "the position is kept");
    until("the runner sees it", || async {
        rig.report()["phase"] == "disabled"
    })
    .await;
    assert!(!handle.is_finished(), "a disable does not stop the runner");
    let refused = rig
        .http
        .post(format!("{}/v1/paper/accounts/p1/orders", rig.markets))
        .bearer_auth(TOKEN)
        .json(
            &json!({"client_order_id": "a1-x-9", "venue": "hyperliquid", "ticker": "BTC",
                      "side": "buy", "size": "0.05", "type": "limit", "limit_price": "900"}),
        )
        .send()
        .await
        .unwrap();
    assert_eq!(refused.status().as_u16(), 403, "a further order is refused");

    // Restarted and enabled: it starts from its book and places nothing again.
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
    rig.switch(true).await;
    let (stop, handle) = start(registry(), rig.settings());
    until("running again", || async {
        rig.report()["phase"] == "running"
    })
    .await;
    rig.publish(&["BTC"], vec![quote(), quote()]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        rig.orders_under("s1").await.is_empty(),
        "nothing placed again"
    );
    assert_eq!(rig.positions().await, position);
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_runner_with_no_record_or_a_refused_token_does_not_start() {
    let rig = rig().await;
    let registry =
        || Registry::new().register("a1", || Box::new(galata_algo::example::Quiet::default()));
    let (_stop, handle) = start(registry(), rig.settings());
    let why = handle.await.unwrap().unwrap_err();
    assert!(
        why.contains("refused this algo's token"),
        "no record holds its digest: {why}"
    );
    rig.setup().await;
    let mut other = rig.settings();
    other.name = "a2".into();
    let (_stop, handle) = start(
        Registry::new().register("a2", || Box::new(galata_algo::example::Quiet::default())),
        other,
    );
    // a2 presents a1's token, which is accepted, and has no record of its own.
    let why = handle.await.unwrap().unwrap_err();
    assert!(why.contains("a2 has no record"), "{why}");
}

/// Fails on the first quote it is handed.
struct Buggy;

impl Algo for Buggy {
    fn declare(&self, _scope: &Scope) -> Declared {
        Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
    }
    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        ctx.place(Order::market_buy("hyperliquid", "BTC", n("0.05")));
        panic!("a bug in the algo");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failing_algo_stops_its_runner_alone_sends_nothing_and_says_so() {
    let rig = rig().await;
    rig.setup().await;
    rig.switch(true).await;
    let (_stop, handle) = start(
        Registry::new().register("a1", || Box::new(Buggy)),
        rig.settings(),
    );
    until("running", || async { rig.report()["phase"] == "running" }).await;
    rig.publish(&["BTC"], vec![quote()]).await;
    let why = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the runner stops")
        .unwrap()
        .unwrap_err();
    assert!(
        why.contains("on_market") && why.contains("a bug in the algo"),
        "{why}"
    );
    let report = rig.report();
    assert!(
        report["last_failure"]["what"]
            .as_str()
            .unwrap()
            .contains("a bug in the algo"),
        "{report}"
    );
    assert!(report["last_failure"]["at_micros"].is_i64());
    assert!(
        report["last_order"].is_null(),
        "what it asked before failing was not sent"
    );
    assert!(rig.positions().await.is_empty());
    let (_, record) = rig.op(reqwest::Method::GET, "/v1/algos/a1", None).await;
    assert_eq!(record["enabled"], true, "a failure does not disable it");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scope_across_two_venues_is_handed_from_both() {
    let rig = rig().await;
    let option = "HYPE-20261225-40-C";
    rig.publish(&["HYPE"], vec![terms(), quote()]).await;
    rig.publish_on("derive-xyz", &[option], vec![terms(), quote()])
        .await;
    rig.setup_in(json!([
        {"venue": "hyperliquid", "ticker": "HYPE"},
        {"venue": "derive-xyz", "ticker": option},
    ]))
    .await;
    rig.switch(true).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let watching = seen.clone();
    let registry = Registry::new().register("a1", move || {
        Box::new(Watcher {
            seen: watching.clone(),
            declare: Vec::new(),
        })
    });
    let (stop, handle) = start(registry, rig.settings());
    until("running", || async { rig.report()["phase"] == "running" }).await;
    rig.publish(&["HYPE", "BTC"], vec![quote()]).await;
    rig.publish_on("derive-xyz", &[option], vec![quote()]).await;
    until("both venues", || async { seen.lock().unwrap().len() >= 2 }).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut got = seen.lock().unwrap().clone();
    got.sort();
    assert_eq!(
        got,
        vec![
            "HYPE:quotes".to_string(),
            format!("derive-xyz/{option}:quotes")
        ],
        "its scope on both venues, and no BTC"
    );
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

/// Places on BTC, which it reads besides a HYPE scope, on its first quote.
struct Stray {
    done: bool,
}

impl Algo for Stray {
    fn declare(&self, scope: &Scope) -> Declared {
        Declared::market(
            scope
                .instruments()
                .into_iter()
                .chain([Instrument::new("hyperliquid", "BTC")]),
            [Kind::Quotes],
        )
    }
    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        if !self.done {
            self.done = true;
            ctx.place(Order::limit_buy("hyperliquid", "BTC", n("0.05"), n("900")));
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_order_outside_the_scope_is_not_sent_and_a_scope_change_restarts_the_runner() {
    let rig = rig().await;
    rig.publish(&["HYPE"], vec![terms(), quote()]).await;
    rig.setup_in(json!([{"venue": "hyperliquid", "ticker": "HYPE"}]))
        .await;
    rig.switch(true).await;
    let (_stop, handle) = start(
        Registry::new().register("a1", || Box::new(Stray { done: false })),
        rig.settings(),
    );
    until("running", || async { rig.report()["phase"] == "running" }).await;
    rig.publish(&["BTC"], vec![quote()]).await;
    until("refused", || async {
        rig.report()["last_order"]["status"] == "refused"
    })
    .await;
    assert!(rig.orders_under("s1").await.is_empty(), "nothing sent");

    // A new scope, made while disabled: the runner exits to follow it.
    rig.switch(false).await;
    let (status, body) = rig
        .op(
            reqwest::Method::PUT,
            "/v1/algos/a1",
            Some(json!({
                "strategy": "s1",
                "alias": "p1",
                "token_sha256": digest(TOKEN.as_bytes()),
                "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
            })),
        )
        .await;
    assert_eq!(status, 200, "{body}");
    let why = tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the runner exits")
        .unwrap()
        .unwrap_err();
    assert!(why.contains("scope of a1 changed"), "{why}");
}

/// Records the HYPE size step it reads on each quote.
struct StepReader {
    steps: Arc<Mutex<Vec<Option<Num>>>>,
}

impl Algo for StepReader {
    fn declare(&self, scope: &Scope) -> Declared {
        Declared::market(scope.instruments(), [Kind::Quotes])
    }
    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        let step = ctx.terms("hyperliquid", "HYPE").map(|t| t.lot_size);
        self.steps.lock().unwrap().push(step);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algo_reads_the_terms_galata_markets_states_and_newer_ones_replace_them() {
    let rig = rig().await;
    rig.publish(&["HYPE"], vec![quote()]).await;
    rig.state_terms("HYPE", "0.01");
    rig.setup_in(json!([{"venue": "hyperliquid", "ticker": "HYPE"}]))
        .await;
    rig.switch(true).await;
    let steps = Arc::new(Mutex::new(Vec::new()));
    let reading = steps.clone();
    let registry = Registry::new().register("a1", move || {
        Box::new(StepReader {
            steps: reading.clone(),
        })
    });
    let (stop, handle) = start(registry, rig.settings());
    until("running", || async { rig.report()["phase"] == "running" }).await;
    // No instrument message has crossed the window since the runner began.
    rig.publish(&["HYPE"], vec![quote()]).await;
    until("a quote", || async { !steps.lock().unwrap().is_empty() }).await;
    assert_eq!(
        steps.lock().unwrap()[0],
        Some(n("0.01")),
        "galata-markets' terms"
    );

    // Capture publishes newer terms: they replace galata-markets'.
    let mut newer = match terms() {
        Event::Instrument(i) => i,
        _ => unreachable!(),
    };
    newer.lot_size = n("0.1");
    rig.publish(&["HYPE"], vec![Event::Instrument(newer), quote()])
        .await;
    until("the newer step", || async {
        steps.lock().unwrap().last() == Some(&Some(n("0.1")))
    })
    .await;
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn terms_galata_markets_does_not_have_at_the_start_are_read_again_until_it_does() {
    let rig = rig().await;
    rig.publish(&["HYPE"], vec![quote()]).await;
    rig.setup_in(json!([{"venue": "hyperliquid", "ticker": "HYPE"}]))
        .await;
    rig.switch(true).await;
    let steps = Arc::new(Mutex::new(Vec::new()));
    let reading = steps.clone();
    let registry = Registry::new().register("a1", move || {
        Box::new(StepReader {
            steps: reading.clone(),
        })
    });
    let (stop, handle) = start(registry, rig.settings());
    until("running", || async { rig.report()["phase"] == "running" }).await;
    rig.publish(&["HYPE"], vec![quote()]).await;
    until("a quote", || async { !steps.lock().unwrap().is_empty() }).await;
    assert_eq!(steps.lock().unwrap()[0], None, "no terms yet, and it runs");

    // galata-markets learns them; the runner's next read hands them over,
    // with no instrument message on the window.
    rig.state_terms("HYPE", "0.01");
    let deadline = std::time::Instant::now() + galata_algo::run::TERMS_RETRY_FIRST * 3;
    loop {
        rig.publish(&["HYPE"], vec![quote()]).await;
        if steps.lock().unwrap().last() == Some(&Some(n("0.01"))) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the terms were not read again"
        );
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    }
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

/// Buys once on each quote, and keeps what it was told: each refusal, and
/// whether it read as paused.
struct Adder {
    refused: Arc<Mutex<Vec<String>>>,
    paused: Arc<Mutex<Vec<bool>>>,
}

impl Algo for Adder {
    fn declare(&self, _scope: &Scope) -> Declared {
        Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
    }
    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        self.paused.lock().unwrap().push(ctx.paused());
        ctx.place(Order::limit_buy("hyperliquid", "BTC", n("0.05"), n("900")));
    }
    fn on_refused(&mut self, _ctx: &mut Ctx, _id: &str, reason: &str) {
        self.refused.lock().unwrap().push(reason.to_string());
    }
}

/// `add-controlroom-algos`, "A refused add while paused" and "Resuming": a
/// paused algo's adding order is answered to it as refused because it is
/// paused, no failure is recorded, and the runner neither stops nor restarts.
#[tokio::test(flavor = "multi_thread")]
async fn a_paused_algos_add_is_refused_to_it_as_paused_and_is_no_failure() {
    let rig = rig().await;
    rig.setup().await;
    let refused = Arc::new(Mutex::new(Vec::new()));
    let paused = Arc::new(Mutex::new(Vec::new()));
    let (r, p) = (refused.clone(), paused.clone());
    let registry = Registry::new().register("a1", move || {
        Box::new(Adder {
            refused: r.clone(),
            paused: p.clone(),
        })
    });
    rig.switch(true).await;
    let (status, body) = rig
        .op(reqwest::Method::POST, "/v1/algos/a1/pause", None)
        .await;
    assert_eq!(status, 200, "{body}");
    let (stop, handle) = start(registry, rig.settings());
    until("running, paused", || async {
        let report = rig.report();
        report["phase"] == "running" && report["paused"] == true
    })
    .await;
    let run = rig.report()["run"].clone();

    rig.publish(&["BTC"], vec![quote()]).await;
    until("the refusal reaches the algo", || async {
        !refused.lock().unwrap().is_empty()
    })
    .await;
    assert!(
        refused.lock().unwrap()[0].contains("paused"),
        "{:?}",
        refused.lock().unwrap()
    );
    assert_eq!(paused.lock().unwrap().first(), Some(&true));
    until("the report says refused", || async {
        rig.report()["last_order"]["status"] == "refused"
    })
    .await;
    let report = rig.report();
    assert!(report["last_failure"].is_null(), "no failure: {report}");
    assert_eq!(report["phase"], "running", "{report}");
    assert!(rig.orders_under("s1").await.is_empty(), "nothing placed");

    // Resumed, with no restart: it reads as not paused, and its order rests.
    let (status, body) = rig
        .op(reqwest::Method::POST, "/v1/algos/a1/resume", None)
        .await;
    assert_eq!(status, 200, "{body}");
    until("the runner sees the resume", || async {
        rig.report()["paused"] == false
    })
    .await;
    rig.publish(&["BTC"], vec![quote()]).await;
    until("its order rests", || async {
        !rig.orders_under("s1").await.is_empty()
    })
    .await;
    assert_eq!(paused.lock().unwrap().last(), Some(&false));
    assert!(!handle.is_finished(), "neither stopped the runner");
    assert_eq!(rig.report()["run"], run, "the same run: no restart");
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}

// ---- an option chain (add-derive-algo-execution) ----------------------------

/// `YYYYMMDD` of the day `days` after today, UTC.
fn day_after(days: i64) -> String {
    let z = galata_markets::now_micros() / 86_400_000_000 + days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!("{y:04}{m:02}{d:02}")
}

/// Follows one option of its chain on start; says what it is handed.
struct Chaser {
    option: String,
    seen: Arc<Mutex<Vec<String>>>,
    listed: Arc<Mutex<Vec<String>>>,
}

impl Algo for Chaser {
    fn declare(&self, _scope: &Scope) -> Declared {
        Declared::market([], [Kind::Quotes])
    }
    fn on_start(&mut self, ctx: &mut Ctx, _book: &Book) {
        // A listing the runner read before the algo was running is kept, not
        // handed: it is in the chain's options at start (core, "Kept in every
        // phase, handed while running"). The runner's first read of its
        // chains races the start, so the listing reaches the algo here or
        // through `on_listing`, and either is its chain's listing reaching it.
        let mut listed = self.listed.lock().unwrap();
        listed.extend(
            ctx.chain_options("derive-xyz", "BTC")
                .iter()
                .map(|o| o.ticker.clone()),
        );
        drop(listed);
        ctx.follow(Instrument::new("derive-xyz", &self.option));
    }
    fn on_market(&mut self, _ctx: &mut Ctx, envelope: &Envelope) {
        let ticker = envelope.ticker().unwrap().as_str().to_string();
        self.seen.lock().unwrap().push(ticker);
    }
    fn on_listing(&mut self, _ctx: &mut Ctx, listing: &galata_algo::ChainListing) {
        let mut listed = self.listed.lock().unwrap();
        listed.extend(listing.listed.iter().map(|o| o.ticker.clone()));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_algo_follows_an_option_of_its_chain_and_is_handed_its_quotes() {
    use galata_wire::watchlist::{Contract, Listed, Listing, OptionTerms, Right};
    let rig = rig().await;
    let option = format!("BTC-{}-60000-P", day_after(10));
    // Derive's listing of BTC's options, as its capture publishes it.
    let listing = Listing {
        venue: "derive-xyz".into(),
        part: "BTC".into(),
        dex: None,
        read_at_micros: galata_markets::now_micros(),
        refresh_secs: 1_800,
        quote: None,
        instruments: vec![Listed {
            name: option.clone(),
            ticker: option.clone(),
            contract: Contract::Option(OptionTerms {
                underlying: "BTC".into(),
                strike: "60000".into(),
                expiry_micros: galata_markets::now_micros() + 10 * 86_400_000_000,
                right: Right::Put,
            }),
            active: true,
        }],
    };
    let derive = connect_with(
        &rig.broker,
        "datawatch-derive-xyz",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("derive-xyz")),
    )
    .await;
    async_nats::jetstream::new(derive)
        .publish(
            "listings.derive-xyz.BTC",
            serde_json::to_vec(&listing).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    until("the listing read", || async {
        !rig.listings.of("derive-xyz").is_empty()
    })
    .await;
    rig.setup_in(json!([{"venue": "derive-xyz", "chain": "BTC", "max_days": 30}]))
        .await;
    rig.switch(true).await;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let listed = Arc::new(Mutex::new(Vec::new()));
    let (s, l, o) = (seen.clone(), listed.clone(), option.clone());
    let registry = Registry::new().register("a1", move || {
        Box::new(Chaser {
            option: o.clone(),
            seen: s.clone(),
            listed: l.clone(),
        })
    });
    let (stop, handle) = start(registry, rig.settings());
    until("running", || async { rig.report()["phase"] == "running" }).await;
    // On the watchlist, added by the algo, with no restart.
    until("followed", || async {
        let (_, watchlist) = rig.op(reqwest::Method::GET, "/v1/watchlist", None).await;
        watchlist["entries"].as_array().is_some_and(|e| {
            e.iter()
                .any(|e| e["ticker"] == option && e["added_by"] == "algo:a1")
        })
    })
    .await;
    // Its quotes reach the algo once its window is widened.
    until("handed", || async {
        rig.publish_on("derive-xyz", &[option.as_str()], vec![quote()])
            .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        seen.lock().unwrap().contains(&option)
    })
    .await;
    // And its chain's listing reached it.
    until("listed", || async {
        listed.lock().unwrap().contains(&option)
    })
    .await;
    assert_eq!(rig.report()["phase"], "running", "no restart");
    stop.send(()).unwrap();
    handle.await.unwrap().unwrap();
}
