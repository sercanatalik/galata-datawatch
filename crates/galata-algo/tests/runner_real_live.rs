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
    placed: bool,
    fills: Arc<Mutex<Vec<String>>>,
}

impl Algo for Poster {
    fn declare(&self, _scope: &Scope) -> Declared {
        Declared::market([Instrument::new("hyperliquid", "BTC")], [Kind::Quotes])
    }
    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {}
    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        if self.placed {
            return;
        }
        self.placed = true;
        let mut order = Order::limit_buy("hyperliquid", "BTC", n("0.001"), n("700"));
        order.time_in_force = galata_algo::TimeInForce::Alo;
        ctx.place(order);
    }
    fn on_account(&mut self, _ctx: &mut Ctx, envelope: &Envelope) {
        if let Event::Fill(f) = &envelope.event {
            self.fills.lock().unwrap().push(f.trade_id.clone());
        }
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
            instruments: vec![Listed {
                name: "BTC".into(),
                ticker: "BTC".into(),
                contract: Contract::Perpetual,
                active: true,
            }],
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

    // Both algos' records, on the one account, enabled.
    for (name, strategy) in [("a1", "s1"), ("a2", "s2")] {
        let (status, body) = op(
            reqwest::Method::PUT,
            format!("/v1/algos/{name}"),
            Some(json!({
                "strategy": strategy, "venue": "hyperliquid", "alias": "acct_s1",
                "token_sha256": digest(token(name).as_bytes()),
                "scope": [{"venue": "hyperliquid", "ticker": "BTC"}],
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

    // The two runners.
    let mut fills = BTreeMap::new();
    for name in ["a1", "a2"] {
        let seen = Arc::new(Mutex::new(Vec::new()));
        fills.insert(name, seen.clone());
        let registry = Registry::new().register(name, move || {
            Box::new(Poster {
                placed: false,
                fills: seen.clone(),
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
        tokio::spawn(galata_algo::run(registry, settings, std::future::pending()));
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
}
