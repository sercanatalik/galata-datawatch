//! The restore test's own steps against real files and a real `nats-server`
//! (`add-state-backup`, task 6.1): a restored record reads, a restored state
//! folder rebuilds empty buckets to its key counts, and a corrupted segment
//! fails its step, by name.

use std::path::Path;
use std::sync::Arc;

use arrow::array::{Int64Array, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use galata_backup::restore::{read_record, rebuild_buckets};
use galata_broker::streams::{ALGOS_BUCKET, STRATEGIES_BUCKET, WATCHLIST_BUCKET};
use galata_segments::{Codec, Cursor, write_segment};
use serde_json::json;

fn segment(dir: &Path, seq: u64) -> std::path::PathBuf {
    std::fs::create_dir_all(dir).unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("recv_micros", DataType::Int64, false),
        Field::new("kind", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec!["fill"; 3])),
        ],
    )
    .unwrap();
    let cursor = Cursor::Time {
        first_micros: 10,
        last_micros: 30,
        pid: 1,
        seq,
    };
    write_segment(dir, cursor, &batch, Codec::Zstd).unwrap()
}

#[test]
fn a_restored_record_reads_and_a_corrupted_segment_fails_its_step() {
    let d = tempfile::tempdir().unwrap();
    let ledger = d.path().join("ledger");
    let part = ledger.join("venue=derive-xyz/account=a/kind=fills/date=2026-12-01");
    segment(&part, 1);
    let second = segment(&part, 2);
    assert_eq!(read_record(&ledger).unwrap(), "2 segments, 6 rows");

    std::fs::write(&second, b"not a parquet file").unwrap();
    let refused = read_record(&ledger).unwrap_err();
    assert!(refused.contains("does not read"), "{refused}");
}

/// A segment of forty answers of a megabyte each: several row groups, and
/// more than a read holds at once.
fn wide_segment(dir: &std::path::Path, seq: u64) -> std::path::PathBuf {
    let schema = Arc::new(Schema::new(vec![
        Field::new("recv_micros", DataType::Int64, false),
        Field::new("kind", DataType::Utf8, false),
    ]));
    let answers: Vec<String> = (0..40)
        .map(|i| format!("{{\"oid\":{i}}},").repeat(100_000))
        .collect();
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from((0..40).collect::<Vec<i64>>())),
            Arc::new(StringArray::from(answers)),
        ],
    )
    .unwrap();
    let cursor = Cursor::Time {
        first_micros: 0,
        last_micros: 39,
        pid: 1,
        seq,
    };
    write_segment(dir, cursor, &batch, Codec::Zstd).unwrap()
}

#[test]
fn a_record_holding_a_wide_segment_reads_and_one_that_fails_part_way_fails_its_step() {
    let d = tempfile::tempdir().unwrap();
    let ledger = d.path().join("ledger");
    let fills = ledger.join("venue=derive-xyz/account=a/kind=fills/date=2026-12-01");
    let orders = ledger.join("venue=derive-xyz/account=a/kind=order_updates/date=2026-12-01");
    segment(&fills, 1);
    let wide = wide_segment(&orders, 1);
    assert!(
        galata_segments::row_groups_for_range(&wide, 0, 1)
            .unwrap()
            .1
            > 1,
        "the wide segment is several row groups"
    );
    assert_eq!(read_record(&ledger).unwrap(), "2 segments, 43 rows");

    // Its footer is whole and it opens; a page half-way through is not what
    // was written. The step fails on it, and says which segment.
    let mut bytes = std::fs::read(&wide).unwrap();
    let third = bytes.len() / 3;
    for byte in &mut bytes[third..third + 200] {
        *byte = !*byte;
    }
    std::fs::write(&wide, bytes).unwrap();
    assert!(galata_segments::stream_segment(&wide).is_ok(), "it opens");
    let refused = read_record(&ledger).unwrap_err();
    assert!(
        refused.contains("segment 2 of the record does not read"),
        "{refused}"
    );
}

#[tokio::test]
async fn a_restored_state_folder_rebuilds_empty_buckets_to_its_key_counts() {
    let d = tempfile::tempdir().unwrap();
    let state = d.path().join("state");
    std::fs::create_dir_all(&state).unwrap();
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let log = galata_markets::state::StateLog::open(&state).unwrap();
    log.change(
        STRATEGIES_BUCKET,
        "hyperliquid.acct.1",
        Some(json!({"strategy": "trend"})),
        "operator",
    )
    .unwrap();
    log.change(
        STRATEGIES_BUCKET,
        "hyperliquid.acct.2",
        Some(json!({"strategy": "carry"})),
        "operator",
    )
    .unwrap();
    log.change(STRATEGIES_BUCKET, "hyperliquid.acct.2", None, "operator")
        .unwrap();
    log.change(
        WATCHLIST_BUCKET,
        "BTC",
        Some(json!({"ticker": "BTC"})),
        "operator",
    )
    .unwrap();
    drop(log);
    let _ = ALGOS_BUCKET;

    let nats = support_nats_server();
    let said = rebuild_buckets(&state, &nats, d.path()).await.unwrap();
    assert!(said.contains(&format!("{STRATEGIES_BUCKET} 1")), "{said}");
    assert!(said.contains(&format!("{WATCHLIST_BUCKET} 1")), "{said}");
    assert!(said.contains(&format!("{ALGOS_BUCKET} 0")), "{said}");

    let refused = rebuild_buckets(&d.path().join("absent"), &nats, d.path())
        .await
        .unwrap_err();
    assert!(refused.contains("no state folder"), "{refused}");
}

/// The first `nats-server` on PATH, as the broker rig finds it.
fn support_nats_server() -> std::path::PathBuf {
    std::env::var_os("PATH")
        .and_then(|paths| {
            std::env::split_paths(&paths)
                .map(|dir| dir.join("nats-server"))
                .find(|c| c.is_file())
        })
        .expect("no nats-server on PATH: this test runs a real broker")
}
