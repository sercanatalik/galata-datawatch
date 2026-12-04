//! galata-backup against a real `nats-server` running the generated table
//! (`add-state-backup`, task 3.1): changes made while it is stopped arrive
//! once each, in order, when it starts; one handed again is not written twice.

#[path = "../../galata-broker/tests/support/mod.rs"]
mod support;

use std::time::Duration;

use galata_backup::{Copied, copy, file_of};
use galata_broker::streams::{
    self, EXEC_BUCKET, EXEC_STREAM, STRATEGIES_BUCKET, STRATEGIES_STREAM,
};
use galata_broker::{
    BUS_ADMIN, BUS_ADMIN_INBOX, GALATA_BACKUP, GALATA_BACKUP_INBOX, GALATA_MARKETS,
    GALATA_MARKETS_INBOX,
};
use support::{Broker, connect_with};

async fn as_identity(broker: &Broker, identity: &str, inbox: &str) -> async_nats::Client {
    connect_with(
        broker,
        identity,
        async_nats::ConnectOptions::new().custom_inbox_prefix(inbox),
    )
    .await
}

fn lines(path: &std::path::Path) -> Vec<Copied> {
    std::fs::read_to_string(path)
        .unwrap_or_default()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn changes_made_while_it_is_stopped_arrive_once_each_in_order() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    streams::apply_consumers(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    let kv = async_nats::jetstream::new(markets)
        .get_key_value(STRATEGIES_BUCKET)
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = file_of(dir.path(), STRATEGIES_STREAM);

    // Three overrides set while galata-backup is down; one then cleared.
    kv.put("k1", r#"{"strategy":"a"}"#.into()).await.unwrap();
    kv.put("k2", r#"{"strategy":"b"}"#.into()).await.unwrap();
    kv.put("k3", r#"{"strategy":"c"}"#.into()).await.unwrap();
    kv.delete("k2").await.unwrap();

    let backup = as_identity(&broker, GALATA_BACKUP, GALATA_BACKUP_INBOX).await;
    let run = tokio::spawn(copy(
        backup.clone(),
        STRATEGIES_STREAM,
        dir.path().to_path_buf(),
    ));
    for _ in 0..100 {
        if lines(&path).len() == 4 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    run.abort();
    let copied = lines(&path);
    let keys: Vec<(&str, &str)> = copied
        .iter()
        .map(|c| (c.subject.as_str(), c.operation.as_str()))
        .collect();
    assert_eq!(
        keys,
        vec![
            ("$KV.STRATEGIES.k1", "put"),
            ("$KV.STRATEGIES.k2", "put"),
            ("$KV.STRATEGIES.k3", "put"),
            ("$KV.STRATEGIES.k2", "del"),
        ]
    );
    assert_eq!(copied[0].payload["strategy"], "a");
    assert!(copied.windows(2).all(|w| w[0].stream_seq < w[1].stream_seq));

    // Started again: one more change arrives, and nothing is written twice.
    kv.put("k4", r#"{"strategy":"d"}"#.into()).await.unwrap();
    let run = tokio::spawn(copy(backup, STRATEGIES_STREAM, dir.path().to_path_buf()));
    for _ in 0..100 {
        if lines(&path).len() == 5 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    run.abort();
    let copied = lines(&path);
    assert_eq!(copied.len(), 5, "{copied:?}");
    assert_eq!(copied[4].subject, "$KV.STRATEGIES.k4");
}

/// The execution halts are copied too (add-hyperliquid-algo-execution, task
/// 4.3): a halt galata-markets writes reaches the backup host's file.
#[tokio::test(flavor = "multi_thread")]
async fn a_halt_is_copied() {
    let broker = Broker::start();
    let admin = as_identity(&broker, BUS_ADMIN, BUS_ADMIN_INBOX).await;
    streams::apply(&admin).await;
    streams::apply_consumers(&admin).await;
    let markets = as_identity(&broker, GALATA_MARKETS, GALATA_MARKETS_INBOX).await;
    async_nats::jetstream::new(markets)
        .get_key_value(EXEC_BUCKET)
        .await
        .unwrap()
        .put(
            "hyperliquid.acct_s1",
            r#"{"halted":true,"by":"operator","at":1}"#.into(),
        )
        .await
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = file_of(dir.path(), EXEC_STREAM);
    let backup = as_identity(&broker, GALATA_BACKUP, GALATA_BACKUP_INBOX).await;
    let run = tokio::spawn(copy(backup, EXEC_STREAM, dir.path().to_path_buf()));
    for _ in 0..100 {
        if !lines(&path).is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    run.abort();
    let copied = lines(&path);
    assert_eq!(copied.len(), 1, "{copied:?}");
    assert_eq!(copied[0].subject, "$KV.EXEC.hyperliquid.acct_s1");
    assert_eq!(copied[0].operation, "put");
    assert_eq!(copied[0].payload["halted"], true);
}
