//! `watchlist-api`, against a real `nats-server` (the broker's own test
//! harness, shared by path), through galata-markets' own router. Each venue's
//! capture is played by its own identity, publishing its listing and its
//! status as capture does.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use futures_util::StreamExt;
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX, capture_inbox, streams,
};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_markets::access::{Tokens, token_var};
use galata_markets::watchlist::{Listings, Pinned};
use galata_markets::{Markets, app, routes};
use galata_wire::watchlist::{Contract, Listed, Listing, OptionTerms, Right};
use serde_json::{Value, json};
use support::{Broker, TEST_LEDGER, connect, connect_with};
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

/// The login the Telegram app acts for in these tests.
const OWNER: &str = "owner@example.com";

fn now() -> i64 {
    galata_markets::now_micros()
}

struct Harness {
    _broker: Broker,
    _tape: tempfile::TempDir,
    markets: Arc<Markets>,
    hyperliquid: async_nats::Client,
    /// galata-risk, publishing the book's measurement.
    risk: async_nats::Client,
    /// The ledger, publishing an account's newest sets.
    ledger: async_nats::jetstream::Context,
}

fn perp(ticker: &str, active: bool) -> Listed {
    Listed {
        name: ticker.into(),
        ticker: ticker.into(),
        contract: Contract::Perpetual,
        active,
    }
}

impl Harness {
    /// A broker with the table applied, galata-markets over it with BTC and
    /// ETH pinned on hyperliquid, and each venue's listing as its capture
    /// last read it.
    async fn start() -> Harness {
        let broker = Broker::start();
        let admin = connect_with(
            &broker,
            BUS_ADMIN,
            async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
        )
        .await;
        streams::apply(&admin).await;
        let bus = connect_with(
            &broker,
            GALATA_MARKETS,
            async_nats::ConnectOptions::new().custom_inbox_prefix(GALATA_MARKETS_INBOX),
        )
        .await;
        let hyperliquid = connect_with(
            &broker,
            "datawatch-hyperliquid",
            async_nats::ConnectOptions::new().custom_inbox_prefix(capture_inbox("hyperliquid")),
        )
        .await;
        let risk = connect_with(
            &broker,
            galata_broker::GALATA_RISK,
            async_nats::ConnectOptions::new().custom_inbox_prefix(galata_broker::GALATA_RISK_INBOX),
        )
        .await;
        let ledger = async_nats::jetstream::new(connect(&broker, TEST_LEDGER).await);
        let tape = tempfile::tempdir().unwrap();
        let mut markets = Markets::over(tape.path().to_path_buf());
        markets.bus = Some(bus.clone());
        markets.pinned = ["BTC", "ETH"]
            .map(|t| Pinned {
                venue: "hyperliquid".into(),
                dex: None,
                ticker: t.into(),
            })
            .to_vec();
        markets.listings = Listings::default();
        tokio::spawn(galata_markets::watchlist::follow_listings(
            bus,
            markets.listings.clone(),
        ));
        let harness = Harness {
            _broker: broker,
            _tape: tape,
            markets: Arc::new(markets),
            hyperliquid,
            risk,
            ledger,
        };
        harness
            .list(Listing {
                venue: "hyperliquid".into(),
                part: "main".into(),
                dex: None,
                read_at_micros: now(),
                refresh_secs: 300,
                quote: None,
                instruments: vec![
                    perp("BTC", true),
                    perp("ETH", true),
                    perp("SOL", true),
                    perp("DOGE", true),
                    perp("OLD", false),
                ],
            })
            .await;
        harness
            .list(Listing {
                venue: "hyperliquid".into(),
                part: "xyz".into(),
                dex: Some("xyz".into()),
                read_at_micros: now(),
                refresh_secs: 300,
                quote: None,
                instruments: vec![Listed {
                    name: "xyz:TSLA".into(),
                    ..perp("TSLA", true)
                }],
            })
            .await;
        harness
    }

    /// Publish a listing as hyperliquid's capture does, and wait until
    /// galata-markets has it.
    async fn list(&self, listing: Listing) {
        let js = async_nats::jetstream::new(self.hyperliquid.clone());
        js.publish(
            format!("listings.hyperliquid.{}", listing.part),
            serde_json::to_vec(&listing).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .expect("stored");
        for _ in 0..100 {
            if self
                .markets
                .listings
                .of("hyperliquid")
                .contains_key(&listing.part)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("galata-markets never read the {} listing", listing.part);
    }

    fn app(&self) -> axum::Router {
        app(
            Tokens::from_source(&Stand)
                .unwrap()
                .with_logins([OWNER.to_string()].into()),
            routes(self.markets.clone()),
        )
    }

    async fn send(
        &self,
        client: &str,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut request = Request::builder()
            .method(method)
            .uri(path)
            .header("Authorization", bearer(client));
        // The Telegram app names the login it acts for.
        if client == "telegram" {
            request = request.header("Galata-Acting-For", OWNER);
        }
        let body = match body {
            Some(body) => {
                request = request.header("content-type", "application/json");
                Body::from(body.to_string())
            }
            None => Body::empty(),
        };
        let response = self
            .app()
            .oneshot(request.body(body).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }
}

fn tickers(list: &Value) -> Vec<(String, bool)> {
    list["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| {
            (
                e["ticker"].as_str().unwrap().to_string(),
                e["pinned"].as_bool().unwrap(),
            )
        })
        .collect()
}

#[tokio::test]
async fn a_client_without_the_grant_reads_and_cannot_write() {
    let h = Harness::start().await;
    let (status, _) = h
        .send(
            "watcher",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "ticker": "DOGE"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _) = h
        .send(
            "watcher",
            "DELETE",
            "/v1/watchlist/hyperliquid/main/DOGE",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, list) = h.send("watcher", "GET", "/v1/watchlist", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        tickers(&list),
        [("BTC".to_string(), true), ("ETH".to_string(), true)],
        "DOGE was not added"
    );
}

#[tokio::test]
async fn galata_risk_is_granted_watchlist_adds() {
    let h = Harness::start().await;
    let (status, added) = h
        .send(
            "risk",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "dex": "xyz", "ticker": "TSLA"})),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{added}");
    assert_eq!(added["entry"]["added_by"], "risk");
}

#[tokio::test]
async fn an_add_is_listed_after_the_pinned_and_a_second_add_changes_nothing() {
    let h = Harness::start().await;
    let (status, added) = h
        .send(
            "controlboard",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "dex": "xyz", "ticker": "TSLA"})),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{added}");
    assert_eq!(added["entry"]["key"], "hyperliquid.xyz.TSLA");
    let (_, list) = h.send("watcher", "GET", "/v1/watchlist", None).await;
    assert_eq!(
        tickers(&list),
        [
            ("BTC".to_string(), true),
            ("ETH".to_string(), true),
            ("TSLA".to_string(), false)
        ]
    );
    let (status, again) = h
        .send(
            "operator",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "dex": "xyz", "ticker": "TSLA"})),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(again["already_watched"], true);
    assert_eq!(again["entry"]["added_by"], "controlboard", "unchanged");
    let (status, pinned) = h
        .send(
            "operator",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "ticker": "BTC"})),
        )
        .await;
    assert_eq!(
        (status, pinned["already_watched"].clone()),
        (StatusCode::OK, json!(true))
    );
}

#[tokio::test]
async fn unlisted_and_delisted_are_refused_and_nothing_is_added() {
    let h = Harness::start().await;
    for (ticker, said) in [("FOO", "FOO"), ("OLD", "delisted")] {
        let (status, refused) = h
            .send(
                "operator",
                "POST",
                "/v1/watchlist",
                Some(json!({"venue": "hyperliquid", "ticker": ticker})),
            )
            .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert!(
            refused["error"].as_str().unwrap().contains(said),
            "{refused}"
        );
    }
    let (_, list) = h.send("watcher", "GET", "/v1/watchlist", None).await;
    assert_eq!(list["entries"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn a_pinned_entry_cannot_be_removed_and_an_added_one_can() {
    let h = Harness::start().await;
    let (status, _) = h
        .send(
            "operator",
            "DELETE",
            "/v1/watchlist/hyperliquid/main/BTC",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT);
    h.send(
        "operator",
        "POST",
        "/v1/watchlist",
        Some(json!({"venue": "hyperliquid", "ticker": "SOL"})),
    )
    .await;
    let (status, removed) = h
        .send(
            "operator",
            "DELETE",
            "/v1/watchlist/hyperliquid/main/SOL",
            None,
        )
        .await;
    assert_eq!(
        (status, removed["removed"].clone()),
        (StatusCode::OK, json!(true))
    );
    let (status, again) = h
        .send(
            "operator",
            "DELETE",
            "/v1/watchlist/hyperliquid/main/SOL",
            None,
        )
        .await;
    assert_eq!(
        (status, again["removed"].clone()),
        (StatusCode::OK, json!(false)),
        "absent: nothing changes"
    );
}

#[tokio::test]
async fn an_add_past_the_venues_own_limit_is_a_conflict() {
    let h = Harness::start().await;
    // Hyperliquid's capture, reporting itself at its limit.
    async_nats::jetstream::new(h.hyperliquid.clone())
        .publish(
            "status.hyperliquid",
            json!({
                "venue": "hyperliquid", "observed_at_micros": now(), "connection": "connected",
                "subs_declared": 498, "subs_held": 498, "pairs": [],
                "subscription_limit": 500, "subscriptions_per_instrument": 3
            })
            .to_string()
            .into(),
        )
        .await
        .unwrap();
    tokio::spawn(galata_markets::status::follow(
        h.markets.bus.clone().unwrap(),
        h.markets.statuses.clone(),
    ));
    for _ in 0..100 {
        if h.markets.statuses.of("hyperliquid").is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (status, refused) = h
        .send(
            "operator",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "ticker": "DOGE"})),
        )
        .await;
    assert_eq!(status, StatusCode::CONFLICT, "{refused}");
    assert!(
        refused["error"].as_str().unwrap().contains("500"),
        "{refused}"
    );
}

#[tokio::test]
async fn candidates_say_what_is_watched() {
    let h = Harness::start().await;
    h.send(
        "operator",
        "POST",
        "/v1/watchlist",
        Some(json!({"venue": "hyperliquid", "ticker": "SOL"})),
    )
    .await;
    let (status, found) = h
        .send(
            "watcher",
            "GET",
            "/v1/watchlist/candidates/hyperliquid?q=so",
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let perps = found["perpetuals"].as_array().unwrap();
    assert_eq!(perps.len(), 1);
    assert_eq!(
        (perps[0]["ticker"].clone(), perps[0]["watched"].clone()),
        (json!("SOL"), json!(true))
    );
    let (_, all) = h
        .send(
            "watcher",
            "GET",
            "/v1/watchlist/candidates/hyperliquid",
            None,
        )
        .await;
    let tsla = all["perpetuals"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["ticker"] == "TSLA")
        .unwrap();
    assert_eq!(
        (tsla["dex"].clone(), tsla["watched"].clone()),
        (json!("xyz"), json!(false))
    );
}

#[tokio::test]
async fn an_option_is_offered_by_expiry_and_strike() {
    let h = Harness::start().await;
    let xmas = 1_798_185_600_000_000;
    let option = |name: &str, strike: &str, right| Listed {
        name: name.into(),
        ticker: name.into(),
        contract: Contract::Option(OptionTerms {
            underlying: "BTC".into(),
            strike: strike.into(),
            expiry_micros: xmas,
            right,
        }),
        active: true,
    };
    let derive = connect_with(
        &h._broker,
        "datawatch-derive-xyz",
        async_nats::ConnectOptions::new().custom_inbox_prefix(capture_inbox("derive-xyz")),
    )
    .await;
    let listing = Listing {
        venue: "derive-xyz".into(),
        part: "BTC".into(),
        dex: None,
        read_at_micros: now(),
        refresh_secs: 1_800,
        quote: None,
        instruments: vec![
            option("BTC-20261225-60000-P", "60000", Right::Put),
            option("BTC-20261225-60000-C", "60000", Right::Call),
            option("BTC-20261225-9500-C", "9500", Right::Call),
        ],
    };
    async_nats::jetstream::new(derive)
        .publish(
            "listings.derive-xyz.BTC",
            serde_json::to_vec(&listing).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    for _ in 0..100 {
        if !h.markets.listings.of("derive-xyz").is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let (_, expiries) = h
        .send(
            "watcher",
            "GET",
            "/v1/watchlist/candidates/derive-xyz/BTC",
            None,
        )
        .await;
    assert_eq!(expiries["expiries"][0]["date"], "2026-12-25");
    let (status, added) = h
        .send(
            "controlboard",
            "POST",
            "/v1/watchlist",
            Some(json!({
                "venue": "derive-xyz", "underlying": "BTC", "expiry": "2026-12-25",
                "strike": "60000", "right": "put"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{added}");
    assert_eq!(added["entry"]["venue_name"], "BTC-20261225-60000-P");
    let (_, strikes) = h
        .send(
            "watcher",
            "GET",
            "/v1/watchlist/candidates/derive-xyz/BTC/2026-12-25",
            None,
        )
        .await;
    let strikes = strikes["strikes"].as_array().unwrap();
    assert_eq!(strikes[0]["strike"], "9500", "in strike order");
    assert_eq!(strikes[1]["put"]["watched"], true);
    assert_eq!(strikes[1]["call"]["watched"], false);
}

#[tokio::test]
async fn the_live_list_sends_the_snapshot_then_an_add_made_by_another_client() {
    let h = Harness::start().await;
    let response = h
        .app()
        .oneshot(
            Request::get("/v1/watchlist/live")
                .header("Authorization", bearer("controlboard"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let mut seen = String::new();
    let read_until = |seen: &String, want: &str| seen.contains(want);
    while !read_until(&seen, "event: snapshot") {
        let chunk = tokio::time::timeout(Duration::from_secs(5), body.next())
            .await
            .expect("the snapshot")
            .unwrap()
            .unwrap();
        seen.push_str(&String::from_utf8_lossy(&chunk));
    }
    h.send(
        "operator",
        "POST",
        "/v1/watchlist",
        Some(json!({"venue": "hyperliquid", "ticker": "SOL"})),
    )
    .await;
    while !read_until(&seen, "event: add") {
        let chunk = tokio::time::timeout(Duration::from_secs(5), body.next())
            .await
            .expect("the add within five seconds")
            .unwrap()
            .unwrap();
        seen.push_str(&String::from_utf8_lossy(&chunk));
    }
    assert!(seen.contains("hyperliquid.main.SOL"), "{seen}");
}

#[tokio::test]
async fn with_no_bus_the_list_is_unavailable_and_not_the_pinned_alone() {
    let tape = tempfile::tempdir().unwrap();
    let mut markets = Markets::over(tape.path().to_path_buf());
    markets.pinned = vec![Pinned {
        venue: "hyperliquid".into(),
        dex: None,
        ticker: "BTC".into(),
    }];
    let app = app(
        Tokens::from_source(&Stand).unwrap(),
        routes(Arc::new(markets)),
    );
    let response = app
        .oneshot(
            Request::get("/v1/watchlist")
                .header("Authorization", bearer("watcher"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

/// Derive's perpetuals are a listing under `main` (`add-derive-algo-execution`):
/// one is added as any perpetual is, and its candidates are offered beside the
/// underlyings, never as one.
#[tokio::test]
async fn a_derive_perpetual_is_added_from_its_main_listing() {
    let h = Harness::start().await;
    let derive = connect_with(
        &h._broker,
        "datawatch-derive-xyz",
        async_nats::ConnectOptions::new().custom_inbox_prefix(capture_inbox("derive-xyz")),
    )
    .await;
    let js = async_nats::jetstream::new(derive);
    let option = Listed {
        name: "BTC-20261225-60000-P".into(),
        ticker: "BTC-20261225-60000-P".into(),
        contract: Contract::Option(OptionTerms {
            underlying: "BTC".into(),
            strike: "60000".into(),
            expiry_micros: 1_798_185_600_000_000,
            right: Right::Put,
        }),
        active: true,
    };
    for listing in [
        Listing {
            venue: "derive-xyz".into(),
            part: "BTC".into(),
            dex: None,
            read_at_micros: now(),
            refresh_secs: 1_800,
            quote: None,
            instruments: vec![option],
        },
        Listing {
            venue: "derive-xyz".into(),
            part: "main".into(),
            dex: None,
            read_at_micros: now(),
            refresh_secs: 1_800,
            quote: None,
            instruments: vec![perp("BTC-PERP", true), perp("OLD-PERP", false)],
        },
    ] {
        js.publish(
            format!("listings.derive-xyz.{}", listing.part),
            serde_json::to_vec(&listing).unwrap().into(),
        )
        .await
        .unwrap()
        .await
        .unwrap();
    }
    for _ in 0..100 {
        if h.markets.listings.of("derive-xyz").len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let (status, added) = h
        .send(
            "controlboard",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "derive-xyz", "ticker": "BTC-PERP"})),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{added}");
    assert_eq!(added["entry"]["key"], "derive-xyz.main.BTC-PERP");
    assert_eq!(added["entry"]["kind"], "perpetual");
    let (status, refused) = h
        .send(
            "controlboard",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "derive-xyz", "ticker": "OLD-PERP"})),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");

    let (_, candidates) = h
        .send(
            "watcher",
            "GET",
            "/v1/watchlist/candidates/derive-xyz",
            None,
        )
        .await;
    let underlyings: Vec<&str> = candidates["underlyings"]
        .as_array()
        .unwrap()
        .iter()
        .map(|u| u["underlying"].as_str().unwrap())
        .collect();
    assert_eq!(underlyings, ["BTC"], "{candidates}");
    let perpetuals = candidates["perpetuals"].as_array().unwrap();
    assert_eq!(perpetuals[0]["ticker"], "BTC-PERP", "{candidates}");
    assert_eq!(perpetuals[0]["watched"], true, "{candidates}");
}

impl Harness {
    /// Publish the book's measurement as galata-risk does, holding one perp
    /// leg in `ticker` on `hyperliquid/acct`, measured `age_micros` ago.
    async fn measured(&self, ticker: &str, units: f64, age_micros: i64) {
        let measurement = json!({
            "schema": 3,
            "measured_at": now() - age_micros,
            "breakdown": [{
                "factor": ticker,
                "legs": [{"venue": "hyperliquid", "account": "acct", "instrument": ticker,
                          "leg": "perp", "units": units, "usd": units * 100.0}],
            }],
        });
        async_nats::jetstream::new(self.risk.clone())
            .publish("risk.book.figures", measurement.to_string().into())
            .await
            .unwrap()
            .await
            .expect("stored");
    }

    /// Publish `hyperliquid/acct`'s open orders as the ledger does: one
    /// resting order in each ticker given.
    async fn resting(&self, tickers: &[&str]) {
        use galata_wire::{Account, Envelope, Event, Kind, Order, Side, StateSet, Venue};
        let orders = tickers
            .iter()
            .enumerate()
            .map(|(i, t)| {
                Event::Order(Order {
                    instrument_venue: None,
                    dex: None,
                    market: t.to_string(),
                    side: Side::Bid,
                    order_id: format!("{}", 9_000_000_000u64 + i as u64),
                    client_id: None,
                    order_type: "Limit".into(),
                    trigger_type: None,
                    is_trigger: Some(false),
                    position_tpsl: Some(false),
                    size: None,
                    remaining: None,
                    limit_price: None,
                    trigger_price: None,
                    trigger_condition: None,
                    reduce_only: Some(false),
                    time_in_force: None,
                    status: None,
                    placed_micros: Some(now()),
                    strategy: None,
                    reason: None,
                })
            })
            .collect();
        let envelope = Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            Account::new("acct").unwrap(),
            Some(now()),
            now(),
            Event::StateSet(StateSet::of(Kind::Orders, orders).unwrap()),
        );
        self.ledger
            .publish(
                "accounts.hyperliquid.acct.orders",
                galata_broker::encode(&envelope).unwrap().into(),
            )
            .await
            .unwrap()
            .await
            .expect("stored");
    }
}

/// `watchlist-api`, "Entries can be removed except pinned ones": a market
/// with a live position, or with resting orders, stays; once the last order
/// is gone it is removed; and a book that cannot be told is not removed
/// from blind.
#[tokio::test(flavor = "multi_thread")]
async fn a_market_the_book_holds_or_rests_orders_in_is_not_removed() {
    let h = Harness::start().await;
    for ticker in ["SOL", "DOGE"] {
        let (status, body) = h
            .send(
                "operator",
                "POST",
                "/v1/watchlist",
                Some(json!({"venue": "hyperliquid", "ticker": ticker})),
            )
            .await;
        assert!(status.is_success(), "{ticker}: {body}");
    }
    let remove = |ticker: &'static str| {
        let h = &h;
        async move {
            h.send(
                "operator",
                "DELETE",
                &format!("/v1/watchlist/hyperliquid/main/{ticker}"),
                None,
            )
            .await
        }
    };

    // A live position in SOL.
    h.measured("SOL", 40.0, 0).await;
    let (status, body) = remove("SOL").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.to_string().contains("live position"), "{body}");

    // An order resting in DOGE, and no position in it.
    h.resting(&["DOGE"]).await;
    let (status, body) = remove("DOGE").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(body.to_string().contains("resting orders"), "{body}");

    // The order gone: DOGE is removed.
    h.resting(&[]).await;
    let (status, body) = remove("DOGE").await;
    assert_eq!(
        (status, &body["removed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );

    // A measurement older than galata-risk's cadence allows: not told, not removed.
    h.measured("BTC", 1.0, 20 * 60 * 1_000_000).await;
    let (status, body) = remove("SOL").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");

    // Closed and measured again: SOL is removed.
    h.measured("SOL", 0.0, 0).await;
    let (status, body) = remove("SOL").await;
    assert_eq!(
        (status, &body["removed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
}

/// `conviction-signal`: set on a watched instrument by a granted client, in
/// tenths from -1 to 1 for 1 day, 1 week or 1 month; read by any client as
/// the signal `conviction` / `static`; removed, it is no signal; every change
/// kept; and it outlives galata-markets.
#[tokio::test(flavor = "multi_thread")]
async fn conviction_is_set_by_hand_read_as_a_signal_and_kept() {
    let h = Harness::start().await;
    let path = "/v1/conviction/hyperliquid/main/DOGE";
    let set = |client: &'static str, body: Value| {
        let h = &h;
        async move { h.send(client, "PUT", path, Some(body)).await }
    };
    let signal = |horizon: &'static str| {
        let h = &h;
        async move {
            h.send(
                "mcp",
                "GET",
                &format!("/v1/signals/latest?signal=conviction&horizon={horizon}"),
                None,
            )
            .await
        }
    };

    // Only on a watched instrument.
    let (status, body) = set("telegram", json!({"value": "0.6"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(
        body["error"].as_str().unwrap().contains("not watched"),
        "{body}"
    );
    let (status, _) = h
        .send(
            "operator",
            "POST",
            "/v1/watchlist",
            Some(json!({"venue": "hyperliquid", "ticker": "DOGE"})),
        )
        .await;
    assert!(status.is_success());

    // Off the step, an unknown duration, an ungranted client: refused.
    let (status, _) = set("telegram", json!({"value": "0.65"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = set("telegram", json!({"value": "0.6", "days": 3})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    for client in ["operator", "mcp", "controlboard"] {
        let (status, _) = set(client, json!({"value": "0.6"})).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{client}");
    }

    // Set for a week by default, for the login the app acted for.
    let before = now();
    let (status, body) = set("telegram", json!({"value": "0.6"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let held = &body["conviction"];
    assert_eq!(held["value"], "0.6");
    let at = held["at_micros"].as_i64().unwrap();
    assert!(at >= before);
    assert_eq!(
        held["expires_micros"].as_i64().unwrap(),
        at + 7 * 86_400_000_000
    );
    assert_eq!(
        (&held["by"], &held["login"]),
        (&json!("telegram"), &json!(OWNER))
    );

    // Any client reads it as a signal.
    let (status, body) = signal("static").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1, "{body}");
    assert_eq!(
        (&rows[0]["ticker_i"], &rows[0]["value"]),
        (&json!("DOGE"), &json!(0.6))
    );
    assert_eq!(rows[0]["asof_micros"], at);
    assert_eq!(rows[0]["params"]["login"], OWNER);
    let (status, _) = signal("1d").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // A new value replaces it, for a day.
    let (status, body) = set("telegram", json!({"value": "-1", "days": 1})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let at = body["conviction"]["at_micros"].as_i64().unwrap();
    assert_eq!(body["conviction"]["value"], "-1.0");
    assert_eq!(
        body["conviction"]["expires_micros"].as_i64().unwrap(),
        at + 86_400_000_000
    );

    // It outlives galata-markets: a new one over the same bus reads it.
    let mut again = Markets::over(h._tape.path().to_path_buf());
    again.bus = h.markets.bus.clone();
    let (status, body) = galata_markets::conviction::current(&Arc::new(again), now())
        .await
        .map(|held| (StatusCode::OK, json!(held)))
        .unwrap_or((StatusCode::SERVICE_UNAVAILABLE, Value::Null));
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body[0]["value"], "-1.0", "{body}");

    // Removed: no signal, and removing again changes nothing.
    let (status, body) = h.send("telegram", "DELETE", path, None).await;
    assert_eq!(
        (status, &body["removed"]),
        (StatusCode::OK, &json!(true)),
        "{body}"
    );
    let (_, body) = signal("static").await;
    assert_eq!(body["rows"], json!([]), "{body}");
    let (_, body) = h.send("telegram", "DELETE", path, None).await;
    assert_eq!(body["removed"], false, "{body}");

    // Every change is kept, who made it and when.
    let (status, body) = h.send("mcp", "GET", &format!("{path}/history"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let kept: Vec<(Value, Value)> = body["changes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| (c["value"].clone(), c["by"].clone()))
        .collect();
    assert_eq!(
        kept,
        [
            (json!("0.6"), json!("telegram")),
            (json!("-1.0"), json!("telegram")),
            (Value::Null, json!("telegram")),
        ],
        "{body}"
    );
    // A key never written has no history.
    let (status, body) = h
        .send(
            "mcp",
            "GET",
            "/v1/conviction/hyperliquid/main/BTC/history",
            None,
        )
        .await;
    assert_eq!(
        (status, &body["changes"]),
        (StatusCode::OK, &json!([])),
        "{body}"
    );
}
