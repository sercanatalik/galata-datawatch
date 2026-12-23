//! galata-exec on Derive served against a real `nats-server` and a stand-in
//! venue that stops answering its reads (`execution-gateway`, "A slow venue
//! does not make the heartbeat stale"; `bound-exec-routine-reads` task 3.3).
//!
//! ```text
//!   stand-in venue: open orders, key and MMP reads withheld
//!        |
//!   galata-exec's loop --heartbeat--> exec-derive-xyz.json <-- the guard's read
//! ```
//!
//! On 2026-12-19 two accounts' open-orders reads, each waiting out the HTTP
//! client's 10 s, held the loop for 20 s and 26 s, and the guard cancelled
//! for a stale heartbeat. Here the reads are withheld for 40 s and every
//! heartbeat written stays under 15 s after the one before.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use galata_broker::streams;
use galata_broker::{BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_EXEC, GALATA_EXEC_INBOX};
use galata_exec::derive::{KeyGate, KeyStanding, Subaccounts, check_universes};
use galata_exec::derive_exec::DeriveExec;
use galata_exec::derive_mmp::{MmpGate, check_mmp};
use galata_exec::derive_order::Signer;
use galata_exec::derive_serve::{DeriveServing, serve};
use galata_exec::derive_sign::{Chain, OrderKey};
use galata_exec::derive_standin::DeriveStandin;
use galata_exec::venue::now_ms;
use support::{Broker, connect_with};

const S4: u64 = 125_903;
const S5: u64 = 125_904;

/// The reads withheld: every routine read galata-exec makes on Derive.
const WITHHELD: [&str; 3] = [
    "private/get_open_orders",
    "private/session_keys",
    "private/get_mmp_config",
];

#[tokio::test(flavor = "multi_thread")]
async fn a_venue_that_answers_no_read_for_forty_seconds_never_lets_the_heartbeat_go_stale() {
    let broker = Broker::start();
    let admin = connect_with(
        &broker,
        BUS_ADMIN,
        async_nats::ConnectOptions::new().custom_inbox_prefix(BUS_ADMIN_INBOX),
    )
    .await;
    streams::apply(&admin).await;
    let client = connect_with(
        &broker,
        GALATA_EXEC,
        async_nats::ConnectOptions::new()
            .custom_inbox_prefix(GALATA_EXEC_INBOX)
            .request_timeout(Some(Duration::from_secs(2))),
    )
    .await;

    let v = DeriveStandin::default();
    let now_s = now_ms() / 1000;
    v.with(|s| {
        s.now_s = now_s;
        s.key_on_wallet = true;
        s.instruments = [("ETH-PERP".to_string(), 1)].into();
        for id in [S4, S5] {
            s.universes.insert(id, 1);
            s.set_mmp(id, "ETH", false);
        }
    });
    let subs = Subaccounts(BTreeMap::from([
        ("acct_s4".to_string(), S4),
        ("acct_s5".to_string(), S5),
    ]));
    let declared = subs
        .0
        .keys()
        .map(|a| (a.clone(), "PRIME".to_string()))
        .collect();
    let universes = check_universes(&v, &subs, &declared).await.unwrap();
    let traded = subs
        .0
        .keys()
        .map(|a| (a.clone(), ["ETH".to_string()].into()))
        .collect();
    let mmp = Arc::new(MmpGate::passed(
        check_mmp(&v, &subs, &traded).await.unwrap(),
    ));
    let key = Arc::new(KeyGate::passed(KeyStanding {
        expiry_ms: Some(now_ms() + 30 * 86_400_000),
        days_left: Some(30),
        warn: false,
    }));
    let signer = Signer::new(
        OrderKey::from_hex(&format!("0x{}", "11".repeat(32))).unwrap(),
        Chain::Mainnet,
        [0x22; 20],
    );
    let exec = DeriveExec::new(
        v.clone(),
        signer,
        subs,
        universes,
        key.clone(),
        mmp.clone(),
        600,
    );

    let status = tempfile::tempdir().unwrap();
    let serving = DeriveServing {
        journal_placements: false,
        status: status.path().to_path_buf(),
        books_from_ms: None,
        adopt_after_ms: 0,
        // The checks run during the test too.
        key_check: Duration::from_secs(10),
        warn_days: 7,
        key,
        mmp,
        matching_share: 1.0,
        exec_share: 1.0,
        max_wait_secs: 2,
    };
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let served = tokio::spawn(async move {
        serve(exec, client, serving, async {
            let _ = stopped.await;
        })
        .await
    });

    let venue = galata_exec::config::DERIVE;
    let beat = || galata_exec::run::heartbeat(status.path(), venue);
    for _ in 0..200 {
        if beat().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(beat().is_some(), "galata-exec never wrote a heartbeat");
    // The venue stops answering every routine read.
    v.with(|s| {
        for method in WITHHELD {
            s.delays.insert(method, Duration::from_secs(3_600));
        }
    });

    let stale = Duration::from_secs(galata_exec::config::HEARTBEAT_STALE_SECS).as_millis() as u64;
    let mut last = beat().unwrap();
    let mut longest_gap = 0;
    let began = std::time::Instant::now();
    while began.elapsed() < Duration::from_secs(40) {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let now = now_ms();
        let b = beat().unwrap();
        // What the guard would judge at any moment.
        assert!(
            now.saturating_sub(b) < stale,
            "the guard would judge the heartbeat stale"
        );
        if b != last {
            longest_gap = longest_gap.max(b - last);
            last = b;
        }
        assert!(!served.is_finished(), "galata-exec stopped");
    }
    assert!(
        longest_gap < 15_000,
        "a heartbeat came {longest_gap} ms after the one before"
    );

    let report: serde_json::Value = serde_json::from_slice(
        &std::fs::read(status.path().join(format!("exec-{venue}.json"))).unwrap(),
    )
    .unwrap();
    assert!(
        report["routine_reads_abandoned"].as_u64().unwrap_or(0) >= 2,
        "the withheld reads were abandoned and counted: {report}"
    );
    assert!(report["last_routine_read_abandoned_ms"].as_u64().is_some());
    let _ = stop.send(());
}
