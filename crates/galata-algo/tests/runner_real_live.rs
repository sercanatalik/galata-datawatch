//! Two algos on one real account, end to end (`add-hyperliquid-algo-execution`,
//! task 9.1): a real `nats-server` with the generated table, the real
//! galata-markets on a port, galata-exec against its stand-in venue, and two
//! runners. Each places through galata-markets; galata-exec signs on the
//! sub-account; a fill of one algo's order reaches that algo alone.
//!
//! ```text
//!   runner a1 --+                                             +--> stand-in venue
//!   runner a2 --+--> galata-markets --exec.orders--> galata-exec
//!               ^                                             |
//!               +----------- strategies.<..>.s1 / s2 <--------+<-- the ledger's fills
//! ```

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use galata_algo::{Algo, Book, Ctx, Declared, Instrument, Order, Registry, Scope, Settings};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_ALGOS, GALATA_EXEC, GALATA_EXEC_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX, Subject, streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_exec::accounts::Resolved;
use galata_exec::bus::{Serving, WalletCheck, serve};
use galata_exec::exec::{Assets, Exec};
use galata_exec::sign::{Address, ApiKey, Network};
use galata_exec::standin::Standin;
use galata_exec::venue::{Signer, now_ms};
use galata_markets::access::{Tokens, token_var};
use galata_markets::algos::digest;
use galata_markets::{Markets, service};
use galata_wire::algo_id::AlgoId;
use galata_wire::{Account, Envelope, Event, Kind, Num, Quote, Ticker, Venue};
use serde_json::{Value, json};
use support::{Broker, connect_with};

struct Stand;

impl SecretSource for Stand {
    fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
        Ok(Secret::new(format!("stand-in-{name}")))
    }
}

const SUB: &str = "0x2222222222222222222222222222222222222222";
const MASTER: &str = "0x1111111111111111111111111111111111111111";

fn token(name: &str) -> String {
    format!("algo-token-{name}-0123456789abcdef0123456789abcdef")
}

fn n(s: &str) -> Num {
    Num::from_str(s).unwrap()
}

/// Places one post-only buy far below the market at its first quote, and
/// keeps every fill it is handed.
struct Poster {
    started: Option<Arc<tokio::sync::Notify>>,
    expected_order: Option<(String, String)>,
    expected_revision: Option<u64>,
    observed: bool,
    placed: bool,
    fills: Arc<Mutex<Vec<String>>>,
    /// Each position set and each reset, in the order handed
    /// (`resync-algo-to-venue`).
    handed: Arc<Mutex<Vec<String>>>,
}

impl Algo for Poster {
    fn declare(&self, _scope: &Scope) -> Declared {
        Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
    }
    fn reads_recovered_controllers(&self) -> bool {
        true
    }
    fn on_recovered_controllers(
        &mut self,
        snapshot: Option<&galata_wire::execution::RecoveredControllers>,
    ) {
        assert_eq!(snapshot.map(|r| r.revision), self.expected_revision);
        if let Some(snapshot) = snapshot {
            let children = &snapshot.controllers["goal"];
            assert_eq!(children.len(), 1);
            assert_eq!(children[0].value.venue_id.as_deref(), Some("42"));
            assert_eq!(
                children[0].value.client_id,
                AlgoId {
                    number: 1,
                    run: 1,
                    seq: 2
                }
                .to_cloid()
            );
        }
        self.observed = true;
    }
    fn on_start(&mut self, ctx: &mut Ctx, book: &Book) {
        if let Some((client, oid)) = &self.expected_order {
            let orders = book.open_orders();
            assert_eq!(orders.len(), 1);
            let h = ctx.managed_quote(
                &Instrument::new("hyperliquid", "BTC"),
                galata_wire::Side::Bid,
                Default::default(),
            );
            h.adopt(ctx, orders[0]);
            let tracked = h.resting(ctx, galata_wire::Side::Bid).unwrap();
            assert_eq!(tracked.id(), client);
            assert_eq!(tracked.venue_id(), Some(oid.as_str()));
            assert_eq!(
                h.quote(
                    ctx,
                    galata_wire::Side::Bid,
                    Some(galata_algo::slot::Want::at(n("700"), n("0.001"))),
                    None,
                    Num::ZERO,
                    None
                ),
                galata_algo::slot::Did::Nothing
            );
        }
        assert!(std::mem::take(&mut self.observed));
        if let Some(signal) = &self.started {
            signal.notify_one();
        }
    }
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        if self.placed {
            return;
        }
        self.placed = true;
        let mut order = Order::limit_buy("hyperliquid", "BTC", n("0.001"), n("700"));
        order.time_in_force = galata_algo::TimeInForce::Alo;
        ctx.place(order);
    }
    fn on_uncertain(&mut self, id: &str) {
        self.handed.lock().unwrap().push(format!("uncertain:{id}"));
    }
    fn on_account(&mut self, _ctx: &mut Ctx, envelope: &Envelope) {
        if let Event::Fill(f) = &envelope.event {
            self.fills.lock().unwrap().push(f.trade_id.clone());
        }
        if let Event::StateSet(set) = &envelope.event
            && set.kind == Kind::Positions
        {
            let held: Vec<String> = set
                .rows
                .iter()
                .filter_map(|row| match row {
                    Event::Position(p) => Some(format!("{}={}", p.ticker.as_str(), p.size)),
                    _ => None,
                })
                .collect();
            self.handed
                .lock()
                .unwrap()
                .push(format!("positions:{}", held.join(",")));
        }
    }
    fn on_resync(&mut self, _ctx: &mut Ctx, instrument: &Instrument, book: &Book) {
        let held = book
            .positions()
            .iter()
            .any(|p| p.ticker.as_str() == instrument.ticker);
        self.handed
            .lock()
            .unwrap()
            .push(format!("reset:{}:{held}", instrument.ticker));
    }
}

async fn until<F: std::future::Future<Output = bool>>(what: &str, mut ok: impl FnMut() -> F) {
    for _ in 0..200 {
        if ok().await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("never: {what}");
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "child process supplied with a disposable broker on stdin"]
async fn recovery_observer_child() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let (markets_url, broker_url, resting): (String, String, Option<String>) =
        serde_json::from_reader(std::io::stdin()).unwrap();
    let expected_order = resting.map(|v| serde_json::from_str::<(String, String)>(&v).unwrap());
    assert!(markets_url.starts_with("http://127.0.0.1:"));
    assert!(broker_url.starts_with("nats://127.0.0.1:"));
    let started = Arc::new(tokio::sync::Notify::new());
    let signal = started.clone();
    let name = if expected_order.is_some() { "a2" } else { "a1" };
    let registry = Registry::new().register(name, move || {
        Box::new(Poster {
            started: Some(signal.clone()),
            expected_order: expected_order.clone(),
            expected_revision: (name == "a1").then_some(42),
            observed: false,
            placed: true,
            fills: Default::default(),
            handed: Default::default(),
        })
    });
    let settings = Settings {
        name: name.into(),
        markets_url,
        token: token(name),
        broker_url,
        broker_password: support::password(GALATA_ALGOS),
        status: None,
    };
    tokio::time::timeout(
        Duration::from_secs(12),
        galata_algo::run(registry, settings, started.notified()),
    )
    .await
    .unwrap()
    .unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn two_algos_trade_one_real_account_and_each_hears_its_own_fills_alone() {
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
    std::fs::write(
        status.join("ledger-hyperliquid.json"),
        serde_json::to_vec(&json!({"accounts": {"acct_s1": {
            "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}}))
        .unwrap(),
    )
    .unwrap();

    // Hyperliquid's listing, as its capture publishes it: a record's scope is
    // checked against it.
    {
        use galata_wire::watchlist::{Contract, Listed, Listing};
        let capture = connect_with(
            &broker,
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
            instruments: ["BTC", "ETH"]
                .into_iter()
                .map(|ticker| Listed {
                    name: ticker.into(),
                    ticker: ticker.into(),
                    contract: Contract::Perpetual,
                    active: true,
                })
                .collect(),
        };
        async_nats::jetstream::new(capture)
            .publish(
                "listings.hyperliquid.main",
                serde_json::to_vec(&listing).unwrap().into(),
            )
            .await
            .unwrap()
            .await
            .expect("stored");
    }

    // galata-markets, on a port.
    let bus = connect_with(
        &broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;
    let mut markets = Markets::over(dir.path().join("tape"));
    markets.health.status = status.clone();
    markets
        .exec_accounts
        .insert("hyperliquid".into(), ["acct_s1".to_string()].into());
    tokio::spawn(galata_markets::watchlist::follow_listings(
        bus.clone(),
        markets.listings.clone(),
    ));
    tokio::spawn(galata_markets::algos::follow(
        bus.clone(),
        markets.algos.clone(),
    ));
    markets.bus = Some(bus);
    for _ in 0..100 {
        if markets.listings.of("hyperliquid").contains_key("main") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let app = service(Tokens::from_source(&Stand).unwrap(), Arc::new(markets));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    let http = reqwest::Client::new();
    let op = |method: reqwest::Method, path: String, body: Option<Value>| {
        let (http, url) = (http.clone(), url.clone());
        async move {
            let mut r = http
                .request(method, format!("{url}{path}"))
                .bearer_auth(format!("stand-in-{}", token_var("operator")));
            if let Some(b) = body {
                r = r.json(&b);
            }
            let r = r.send().await.unwrap();
            (
                r.status().as_u16(),
                r.json::<Value>().await.unwrap_or(Value::Null),
            )
        }
    };

    // Both algos' records, on the one account, enabled. Both trade BTC; ETH
    // is in a1's scope alone, so on this account ETH is a1's.
    for (name, strategy) in [("a1", "s1"), ("a2", "s2")] {
        let mut scope = vec![json!({"venue": "hyperliquid", "ticker": "BTC"})];
        if name == "a1" {
            scope.push(json!({"venue": "hyperliquid", "ticker": "ETH"}));
        }
        let (status, body) = op(
            reqwest::Method::PUT,
            format!("/v1/algos/{name}"),
            Some(json!({
                "strategy": strategy, "venue": "hyperliquid", "alias": "acct_s1",
                "token_sha256": digest(token(name).as_bytes()),
                "scope": scope,
                "limits": {"order_usd": "100", "instrument_usd": "100", "gross_usd": "100"},
            })),
        )
        .await;
        assert_eq!(status, 201, "{body}");
        let (status, body) = op(
            reqwest::Method::POST,
            format!("/v1/algos/{name}/enable"),
            None,
        )
        .await;
        assert_eq!(status, 200, "{body}");
    }

    // galata-exec, against its stand-in venue.
    let venue = Standin::default();
    let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
    let agent = signer.address();
    venue.with(|s| {
        s.agents = vec![(
            agent.text(),
            "galata-exec".into(),
            now_ms() + 86_400_000 * 100,
        )]
    });
    let accounts = Resolved(BTreeMap::from([(
        "acct_s1".to_string(),
        Address::parse(SUB).unwrap(),
    )]));
    let assets = Assets::load(&venue, &[]).await.unwrap();
    let exec = Exec::new("hyperliquid", venue.clone(), signer, accounts, assets, 0.9);
    let client = connect_with(
        &broker,
        GALATA_EXEC,
        async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_EXEC_INBOX),
    )
    .await;
    let updates = async_nats::jetstream::new(client.clone());
    let reports = async_nats::jetstream::new(client.clone())
        .get_key_value(galata_broker::streams::PLACEMENTS_BUCKET)
        .await
        .unwrap();
    let key = galata_broker::streams::recovery_report_key("hyperliquid", "acct_s1", 1);
    let snapshot = serde_json::json!({"protocol":"1","body":{"venue":"hyperliquid","alias":"acct_s1","strategy":"s1","number":1,"revision":42,"controllers":{"goal":[{
        "venue":"hyperliquid","alias":"acct_s1","ticker":"BTC","owner":{"strategy":"s1"},
        "intent_id":"intent","logical_id":"goal","permission":"allow_managed",
        "value":{"child_id":"child","client_id":(AlgoId{number:1,run:1,seq:2}.to_cloid()),"venue_id":"42","mode":"managed",
        "state":"open","filled":"0","error":null}
    }]}}});
    reports
        .put(key, serde_json::to_vec(&snapshot).unwrap().into())
        .await
        .unwrap();
    {
        let (venue, status) = (venue.clone(), status.clone());
        tokio::spawn(async move {
            let served = serve(
                exec,
                &venue,
                client,
                Serving {
                    venue: "hyperliquid".into(),
                    aliases: vec!["acct_s1".into()],
                    status,
                    wallet: WalletCheck {
                        master: Address::parse(MASTER).unwrap(),
                        agent,
                        warn_days: 14,
                    },
                    books_from_ms: None,
                    adopt_after_ms: 0,
                    journal_placements: false,
                },
                std::future::pending(),
            )
            .await;
            panic!("galata-exec stopped: {served:?}");
        });
    }
    until("galata-exec's heartbeat", || async {
        galata_exec::run::heartbeat(&status, "hyperliquid").is_some()
    })
    .await;

    let observer = |resting: Option<String>| {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", "recovery_observer_child"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        serde_json::to_writer(child.stdin.take().unwrap(), &(&url, broker.url(), resting)).unwrap();
        async move {
            let result = tokio::task::spawn_blocking(move || child.wait_with_output())
                .await
                .unwrap()
                .unwrap();
            assert!(result.status.success(), "{result:?}");
            assert!(String::from_utf8_lossy(&result.stdout).contains("1 passed"));
        }
    };
    for _ in 0..2 {
        observer(None).await;
        assert!(venue.with(|s| s.sent.iter().all(|b| b["action"]["type"] != "order")));
    }
    // The two runners.
    let mut runners = BTreeMap::new();
    let mut fills = BTreeMap::new();
    let mut handed = BTreeMap::new();
    for name in ["a1", "a2"] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        fills.insert(name, seen.clone());
        let sets = Arc::new(Mutex::new(Vec::new()));
        handed.insert(name, sets.clone());
        let registry = Registry::new().register(name, move || {
            Box::new(Poster {
                started: None,
                expected_order: None,
                expected_revision: (name == "a1").then_some(42),
                observed: false,
                placed: false,
                fills: seen.clone(),
                handed: sets.clone(),
            })
        });
        let settings = Settings {
            name: name.into(),
            markets_url: url.clone(),
            token: token(name),
            broker_url: broker.url(),
            broker_password: support::password(GALATA_ALGOS),
            status: Some(status.clone()),
        };
        runners.insert(
            name,
            tokio::spawn(galata_algo::run(registry, settings, std::future::pending())),
        );
    }
    // A quote of BTC, until each has placed its one order on the sub-account.
    let capture = connect_with(
        &broker,
        "datawatch-hyperliquid",
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(galata_broker::capture_inbox("hyperliquid")),
    )
    .await;
    let placed = || {
        venue.with(|s| {
            s.sent
                .iter()
                .filter(|b| b["action"]["type"] == "order")
                .cloned()
                .collect::<Vec<_>>()
        })
    };
    until("both orders signed on the sub-account", || {
        let capture = capture.clone();
        let placed = placed();
        async move {
            if placed.len() >= 2 {
                return true;
            }
            let at = galata_markets::now_micros();
            let e = Envelope::new(
                Venue::new("hyperliquid").unwrap(),
                Ticker::new("BTC").unwrap(),
                Some(at),
                at,
                Event::Quote(Quote {
                    bid_px: Some(n("1000")),
                    ask_px: Some(n("1001")),
                    bid_sz: Some(n("5")),
                    ask_sz: Some(n("5")),
                    bid_spread: None,
                    ask_spread: None,
                }),
            );
            let subject = Subject::of(&e).unwrap();
            capture
                .publish(
                    subject.as_str().to_string(),
                    galata_broker::encode(&e).unwrap().into(),
                )
                .await
                .unwrap();
            false
        }
    })
    .await;
    let placed = placed();
    assert_eq!(placed.len(), 2);
    for order in &placed {
        assert_eq!(order["vaultAddress"], SUB, "signed on the sub-account");
        assert_eq!(order["action"]["orders"][0]["t"]["limit"]["tif"], "Alo");
    }
    let number_of = |o: &Value| {
        AlgoId::decode(o["action"]["orders"][0]["c"].as_str().unwrap())
            .unwrap()
            .number
    };
    let a1_order = placed
        .iter()
        .find(|o| number_of(o) == 1)
        .expect("a1's order");
    let a1_cloid = a1_order["action"]["orders"][0]["c"]
        .as_str()
        .unwrap()
        .to_string();

    let uncertain = json!({"by":"exec","status":"unknown","at_ms":now_ms(),"cloid":a1_cloid});
    updates
        .publish(
            galata_broker::streams::strategy_subject(
                "hyperliquid",
                "acct_s1",
                "s1",
                "order_updates",
            ),
            serde_json::to_vec(&uncertain).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let expected = format!(
        "uncertain:{}",
        AlgoId::decode(&a1_cloid).unwrap().runner_id("a1")
    );
    until("a1 learns its placement is uncertain", || async {
        handed["a1"].lock().unwrap().contains(&expected)
    })
    .await;
    assert!(
        !handed["a2"]
            .lock()
            .unwrap()
            .iter()
            .any(|e| e.starts_with("uncertain:"))
    );

    // The ledger reports a1's order filled: a1 hears it, a2 does not.
    let ledger = async_nats::jetstream::new(support::connect(&broker, support::TEST_LEDGER).await);
    let at = galata_markets::now_micros();
    for event in [
        Event::OrderUpdate(
            serde_json::from_value(json!({
                "market": "BTC", "side": "bid", "order_id": "4242", "client_id": a1_cloid,
                "order_type": "Limit", "status": "filled",
            }))
            .unwrap(),
        ),
        Event::Fill(
            serde_json::from_value(json!({
                "market": "BTC", "side": "bid", "price": "700", "size": "0.001",
                "fee": "0", "fee_token": "USDC", "order_id": "4242", "trade_id": "t-4242",
            }))
            .unwrap(),
        ),
    ] {
        let envelope = Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            Account::new("acct_s1").unwrap(),
            Some(at),
            at,
            event,
        );
        ledger
            .publish(
                format!("accounts.hyperliquid.acct_s1.{}", envelope.kind().as_str()),
                galata_broker::encode(&envelope).unwrap().into(),
            )
            .await
            .unwrap()
            .await
            .unwrap();
    }
    until("a1 hears its fill", || async {
        fills["a1"].lock().unwrap().contains(&"t-4242".to_string())
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        fills["a2"].lock().unwrap().is_empty(),
        "a2 hears none of a1's fills"
    );
    assert!(
        handed
            .values()
            .all(|h| !h.lock().unwrap().iter().any(|e| e.starts_with("reset:"))),
        "an algo's own fill, in a coin two algos trade, resets nobody"
    );

    // `resync-algo-to-venue`: an order placed by hand sells ETH, which a1
    // alone trades. The venue states the order, with no client id.
    let hand_order = venue.rest(SUB, None);
    let sent_before = venue.with(|s| s.sent.len());
    let at = galata_markets::now_micros();
    let envelope = Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        Account::new("acct_s1").unwrap(),
        Some(at),
        at,
        Event::Fill(
            serde_json::from_value(json!({
                "market": "ETH", "side": "ask", "price": "2000", "size": "0.5",
                "fee": "0", "fee_token": "USDC", "order_id": hand_order.to_string(),
                "trade_id": "t-hand",
            }))
            .unwrap(),
        ),
    );
    ledger
        .publish(
            "accounts.hyperliquid.acct_s1.fills".to_string(),
            galata_broker::encode(&envelope).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    // a1 is handed the fill as its own, its positions with the short, and
    // then one reset for ETH, in that order.
    until("a1 is handed a reset for ETH", || async {
        handed["a1"]
            .lock()
            .unwrap()
            .iter()
            .any(|e| e == "reset:ETH:true")
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let a1 = handed["a1"].lock().unwrap().clone();
    let reset = a1.iter().position(|e| e == "reset:ETH:true").unwrap();
    assert!(
        a1[..reset]
            .last()
            .is_some_and(|set| set.contains("ETH=-0.5")),
        "the position set first, holding what the venue holds: {a1:?}"
    );
    assert_eq!(
        a1.iter().filter(|e| e.starts_with("reset:")).count(),
        1,
        "once: {a1:?}"
    );
    assert!(fills["a1"].lock().unwrap().contains(&"t-hand".to_string()));
    let a2 = handed["a2"].lock().unwrap().clone();
    assert!(
        !a2.iter()
            .any(|e| e.starts_with("reset:") || e.contains("ETH")),
        "a2 is told nothing of it: {a2:?}"
    );
    assert_eq!(
        venue.with(|s| s.sent.len()),
        sent_before,
        "no order and no cancel is sent for a resync"
    );
    // Both reports state it, and neither a size.
    until("a1's report states the reset", || async {
        std::fs::read_to_string(status.join("algo-a1.json"))
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .is_some_and(|r| r["last_reset"]["instrument"] == "hyperliquid:ETH")
    })
    .await;
    until("galata-exec's report states the resync", || async {
        std::fs::read_to_string(status.join("exec-hyperliquid.json"))
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .is_some_and(|r| {
                let account = &r["accounts"]["acct_s1"];
                account["resyncs"][0]["algo"] == "a1"
                    && account["resyncs"][0]["coin"] == "ETH"
                    && account["resyncs"][0]["by"] == "fill"
                    && account.get("hand").is_none()
            })
    })
    .await;

    // Stop the original owner before attaching a new process to its order.
    let runner = runners.remove("a2").unwrap();
    runner.abort();
    assert!(runner.await.unwrap_err().is_cancelled());
    let resting = venue.open_on(SUB);
    let order = resting
        .iter()
        .find(|r| {
            r.cloid
                .as_deref()
                .and_then(AlgoId::decode)
                .is_some_and(|a| a.number == 2)
        })
        .unwrap();
    let expected = AlgoId::decode(order.cloid.as_ref().unwrap())
        .unwrap()
        .runner_id("a2");
    let rows =
        resting
            .iter()
            .map(|r| {
                Event::Order(serde_json::from_value(json!({
        "market":"BTC","side":"bid","order_id":r.oid.to_string(),"client_id":r.cloid,
        "order_type":"Limit","remaining":"0.001","limit_price":"700"
    })).unwrap())
            })
            .collect();
    let at = galata_markets::now_micros();
    let frame = Envelope::for_account(
        Venue::new("hyperliquid").unwrap(),
        Account::new("acct_s1").unwrap(),
        Some(at),
        at,
        Event::StateSet(galata_wire::StateSet::of(Kind::Orders, rows).unwrap()),
    );
    ledger
        .publish(
            format!("accounts.hyperliquid.acct_s1.{}", frame.kind().as_str()),
            galata_broker::encode(&frame).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    let reader = async_nats::jetstream::new(
        galata_algo::bus::connect(&broker.url(), &support::password(GALATA_ALGOS))
            .await
            .unwrap(),
    );
    let account = galata_algo::bus::RealAccount {
        venue: "hyperliquid".into(),
        alias: "acct_s1".into(),
        name: "a2".into(),
        strategy: "s2".into(),
    };
    tokio::time::timeout(
        Duration::from_secs(15),
        until("a2's signed order in the restart book", || async {
            galata_algo::bus::real_book(&reader, &account)
                .await
                .is_ok_and(|b| {
                    b.open_orders()
                        .iter()
                        .any(|o| o.client_id.as_ref() == Some(&expected))
                })
        }),
    )
    .await
    .expect("strategy book read timed out");
    let before = venue.with(|s| {
        s.sent
            .iter()
            .filter(|v| v["action"]["type"] == "order")
            .count()
    });
    observer(Some(
        serde_json::to_string(&(expected, order.oid.to_string())).unwrap(),
    ))
    .await;
    assert_eq!(
        venue.with(|s| s
            .sent
            .iter()
            .filter(|v| v["action"]["type"] == "order")
            .count()),
        before
    );
    assert_eq!(venue.open_on(SUB).len(), resting.len());

    // An unreadable book must not permit a new process to assume it is flat.
    let row = json!({"cloid":order.cloid,"order_id":order.oid.to_string(),"coin":"BTC","side":"bid","remaining":"0.001","price":"700"});
    for bad in [
        json!({"as_of_ms":1,"orders":[row,row]}),
        json!({"as_of_ms":1,"orders":[{"cloid":"broken","order_id":"1","coin":"BTC","side":"bid"}]}),
        json!({"as_of_ms":1,"orders":"broken"}),
        json!({"as_of_ms":u64::MAX,"orders":[row]}),
    ] {
        updates
            .publish(
                streams::strategy_subject("hyperliquid", "acct_s1", "s2", "open_orders"),
                serde_json::to_vec(&bad).unwrap().into(),
            )
            .await
            .unwrap()
            .await
            .unwrap();
        assert!(
            galata_algo::bus::real_book(&reader, &account)
                .await
                .is_err()
        );
    }

    // A strategy that never published starts flat with no orders.
    let unpublished = galata_algo::bus::RealAccount {
        strategy: "s-never".into(),
        name: "a-never".into(),
        ..account.clone()
    };
    let book = galata_algo::bus::real_book(&reader, &unpublished)
        .await
        .unwrap();
    assert!(book.open_orders().is_empty());

    // Unreadable positions stop a start as unreadable orders do.
    let position = json!({"coin":"BTC","size":"0.001","entry_price":"700"});
    for bad in [
        json!({"as_of_ms":1,"positions":[position,position]}),
        json!({"as_of_ms":1,"positions":"broken"}),
    ] {
        updates
            .publish(
                streams::strategy_subject("hyperliquid", "acct_s1", "s2", "positions"),
                serde_json::to_vec(&bad).unwrap().into(),
            )
            .await
            .unwrap()
            .await
            .unwrap();
        assert!(
            galata_algo::bus::real_book(&reader, &account)
                .await
                .is_err()
        );
    }
}
