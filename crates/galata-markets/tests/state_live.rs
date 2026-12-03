//! The state folder against a real `nats-server` running the generated table
//! (`bus-state-export`, `add-state-backup`, tasks 1.3 to 1.6): every change to
//! the authoritative buckets is a line before it is answered; the first start
//! seeds the files; an empty broker is rebuilt from them; a difference is
//! said and overwritten nowhere.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use galata_broker::streams::{self, ALGOS_BUCKET, STRATEGIES_BUCKET, WATCHLIST_BUCKET};
use galata_broker::{BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_MARKETS, GALATA_MARKETS_INBOX};
use galata_datawatch::config::{ConfigError, Secret, SecretSource};
use galata_markets::access::{Tokens, token_var};
use galata_markets::state::{self, StateLog};
use galata_markets::{Markets, service};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use support::{Broker, connect_with};
use tower::ServiceExt;

struct Stand;

impl SecretSource for Stand {
    fn secret(&self, name: &str) -> Result<Secret, ConfigError> {
        Ok(Secret::new(format!("stand-in-{name}")))
    }
}

fn owner_only(dir: &std::path::Path) {
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)).unwrap();
}

async fn markets_client(broker: &Broker) -> async_nats::Client {
    connect_with(
        broker,
        GALATA_MARKETS,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_MARKETS_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await
}

async fn ready() -> Broker {
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    broker
}

async fn ask(app: &axum::Router, method: &str, path: &str, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(path)
                .header(
                    "Authorization",
                    format!("Bearer stand-in-{}", token_var("operator")),
                )
                .header("Content-Type", "application/json")
                .body(Body::from(serde_json::to_vec(&body).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn put(client: &async_nats::Client, bucket: &str, key: &str, value: Value) {
    async_nats::jetstream::new(client.clone())
        .get_key_value(bucket)
        .await
        .unwrap()
        .put(key, serde_json::to_vec(&value).unwrap().into())
        .await
        .unwrap();
}

async fn get(client: &async_nats::Client, bucket: &str, key: &str) -> Option<Value> {
    let bytes = async_nats::jetstream::new(client.clone())
        .get_key_value(bucket)
        .await
        .unwrap()
        .get(key)
        .await
        .unwrap()?;
    serde_json::from_slice(&bytes).ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn each_change_is_a_line_before_it_is_answered_and_an_unwritable_folder_refuses_it() {
    let broker = ready().await;
    let dir = tempfile::tempdir().unwrap();
    owner_only(dir.path());
    let client = markets_client(&broker).await;
    let mut markets = Markets::over(dir.path().join("tape"));
    markets.state = Some(StateLog::open(dir.path()).unwrap());
    markets.bus = Some(client.clone());
    let app = service(Tokens::from_source(&Stand).unwrap(), Arc::new(markets));

    let cid = "0x00000000000000000000000000000abc";
    let path = format!("/v1/strategies/hyperliquid/main/client-ids/{cid}");
    let (status, body) = ask(&app, "PUT", &path, json!({"strategy": "trend"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let lines = state::read(dir.path(), STRATEGIES_BUCKET).unwrap();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0].key, format!("hyperliquid.main.cid.{cid}"));
    assert_eq!(lines[0].value.as_ref().unwrap()["strategy"], "trend");
    assert_eq!(lines[0].client, "operator");

    // Cleared: a line saying the key was deleted.
    let (status, _) = ask(&app, "DELETE", &path, json!(null)).await;
    assert_eq!(status, StatusCode::OK);
    let lines = state::read(dir.path(), STRATEGIES_BUCKET).unwrap();
    assert_eq!(lines.last().unwrap().value, None);

    // A folder it cannot write: refused, and the bucket unchanged.
    use std::os::unix::fs::PermissionsExt;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o500)).unwrap();
    let _ = std::fs::set_permissions(
        dir.path().join("strategies.jsonl"),
        std::fs::Permissions::from_mode(0o400),
    );
    let other = "0x00000000000000000000000000000def";
    let (status, body) = ask(
        &app,
        "PUT",
        &format!("/v1/strategies/hyperliquid/main/client-ids/{other}"),
        json!({"strategy": "trend"}),
    )
    .await;
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    assert_ne!(status, StatusCode::OK, "{body}");
    assert!(body.to_string().contains("not recorded"), "{body}");
    assert_eq!(
        get(
            &client,
            STRATEGIES_BUCKET,
            &format!("hyperliquid.main.cid.{other}")
        )
        .await,
        None,
        "not made"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_start_seeds_the_files_and_a_later_one_says_what_differs() {
    let broker = ready().await;
    let client = markets_client(&broker).await;
    for i in 0..40 {
        put(
            &client,
            STRATEGIES_BUCKET,
            &format!("hyperliquid.main.{i}"),
            json!({"strategy": "s"}),
        )
        .await;
    }
    put(
        &client,
        ALGOS_BUCKET,
        "a1",
        json!({"strategy": "s1", "token_sha256": "ab"}),
    )
    .await;
    let dir = tempfile::tempdir().unwrap();
    owner_only(dir.path());
    let log = StateLog::open(dir.path()).unwrap();
    let synced = state::sync(&client, &log).await;
    assert_eq!(synced.failed, None);
    assert_eq!(synced.seeded[STRATEGIES_BUCKET], 40);
    assert_eq!(synced.seeded[ALGOS_BUCKET], 1);
    let algos = std::fs::read_to_string(dir.path().join("algos.jsonl")).unwrap();
    assert!(!algos.contains("token_sha256"), "{algos}");
    assert!(
        state::read(dir.path(), STRATEGIES_BUCKET)
            .unwrap()
            .iter()
            .all(|l| l.seeded)
    );

    // Seeded once: a second start compares and seeds nothing.
    let again = state::sync(&client, &log).await;
    assert!(
        again.seeded.is_empty() && again.differing.is_empty(),
        "{again:?}"
    );

    // Changed on the bus behind galata-markets: said, and neither copy moved.
    put(
        &client,
        STRATEGIES_BUCKET,
        "hyperliquid.main.7",
        json!({"strategy": "hand"}),
    )
    .await;
    let differs = state::sync(&client, &log).await;
    assert_eq!(
        differs.differing,
        vec![format!("{STRATEGIES_BUCKET}/hyperliquid.main.7")]
    );
    assert_eq!(
        get(&client, STRATEGIES_BUCKET, "hyperliquid.main.7")
            .await
            .unwrap()["strategy"],
        "hand"
    );
    let last = state::last_values(&state::read(dir.path(), STRATEGIES_BUCKET).unwrap());
    assert_eq!(last["hyperliquid.main.7"]["strategy"], "s");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_empty_broker_is_rebuilt_from_the_files_and_a_cleared_key_stays_absent() {
    let dir = tempfile::tempdir().unwrap();
    owner_only(dir.path());
    let log = StateLog::open(dir.path()).unwrap();
    log.change(
        ALGOS_BUCKET,
        "a1",
        Some(json!({"strategy": "s1", "alias": "p1", "enabled": false,
        "changed_by": "operator", "changed_at": 1, "token_sha256": "ab"})),
        "operator",
    )
    .unwrap();
    log.change(
        STRATEGIES_BUCKET,
        "hyperliquid.main.1",
        Some(json!({"strategy": "trend"})),
        "operator",
    )
    .unwrap();
    log.change(
        STRATEGIES_BUCKET,
        "hyperliquid.main.2",
        Some(json!({"strategy": "x"})),
        "operator",
    )
    .unwrap();
    log.change(STRATEGIES_BUCKET, "hyperliquid.main.2", None, "operator")
        .unwrap();
    log.change(
        WATCHLIST_BUCKET,
        "hyperliquid.main.SOL",
        Some(json!({"venue": "hyperliquid"})),
        "operator",
    )
    .unwrap();

    // A new broker volume: every bucket empty.
    let broker = ready().await;
    let client = markets_client(&broker).await;
    let synced = state::sync(&client, &log).await;
    assert_eq!(synced.failed, None);
    assert_eq!(synced.rebuilt[ALGOS_BUCKET], 1);
    assert_eq!(synced.rebuilt[STRATEGIES_BUCKET], 1);
    assert_eq!(synced.rebuilt[WATCHLIST_BUCKET], 1);
    let a1 = get(&client, ALGOS_BUCKET, "a1").await.unwrap();
    assert_eq!(a1["strategy"], "s1");
    assert_eq!(
        a1["token_sha256"], "",
        "no digest was kept: no token is a1's until replaced"
    );
    assert_eq!(
        get(&client, STRATEGIES_BUCKET, "hyperliquid.main.2").await,
        None,
        "cleared"
    );
    assert!(
        get(&client, WATCHLIST_BUCKET, "hyperliquid.main.SOL")
            .await
            .is_some()
    );
}

/// **A lost broker volume reuses no algo number** (add-hyperliquid-algo-
/// execution, task 4.4): the state folder kept records 1 to 3, 3 deleted;
/// on a new broker, where `ALGO_CHANGES` is empty, the next record is 4.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_broker_gives_no_number_the_state_folder_kept() {
    let dir = tempfile::tempdir().unwrap();
    owner_only(dir.path());
    let log = StateLog::open(dir.path()).unwrap();
    for (name, number) in [("a1", 1), ("a2", 2), ("a3", 3)] {
        log.change(
            ALGOS_BUCKET,
            name,
            Some(
                json!({"strategy": format!("s{number}"), "alias": format!("p{number}"),
                "enabled": false, "number": number, "scope": [],
                "changed_by": "operator", "changed_at": 1}),
            ),
            "operator",
        )
        .unwrap();
    }
    log.change(ALGOS_BUCKET, "a3", None, "operator").unwrap();

    let broker = ready().await;
    let client = markets_client(&broker).await;
    let synced = state::sync(&client, &log).await;
    assert_eq!(synced.rebuilt[ALGOS_BUCKET], 2, "a1 and a2");
    let mut markets = Markets::over(dir.path().join("tape"));
    markets.state = Some(log);
    markets.bus = Some(client.clone());
    // A real account galata-exec trades: no paper account need exist.
    markets
        .exec_accounts
        .entry("hyperliquid".into())
        .or_default()
        .insert("main_s2".into());
    tokio::spawn(galata_markets::algos::follow(
        client.clone(),
        markets.algos.clone(),
    ));
    for _ in 0..100 {
        if markets.algos.all().len() == 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let app = service(Tokens::from_source(&Stand).unwrap(), Arc::new(markets));
    let (status, body) = ask(
        &app,
        "PUT",
        "/v1/algos/a4",
        json!({"strategy": "s4", "venue": "hyperliquid", "alias": "main_s2", "token_sha256": "00".repeat(32), "scope": []}),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(
        body["number"], 4,
        "3 was a3's, deleted before the volume was lost: {body}"
    );
}
