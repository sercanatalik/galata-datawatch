//! **The broker's authoritative state, kept on the host** (`bus-state-export`,
//! `add-state-backup`).
//!
//! ```text
//!   a change to ALGOS / STRATEGIES / WATCHLIST / EXEC
//!     1. one line appended to var/state/<bucket>.jsonl, fsynced
//!     2. the bucket written
//!     3. the client answered          (a failed 2 appends an `aborted` line)
//!
//!   at start   files empty, buckets not  -> seed the files from the buckets
//!              buckets all empty, files not -> rebuild the buckets from the files
//!              both held                  -> a key that differs is a finding
//! ```
//!
//! **Only galata-markets writes these buckets**, so a line written here before
//! each write is every change. The files are owner-only and hold no token, no
//! digest, no key and no address: an algo record's digest is left out, so a
//! rebuilt record holds none and that algo's token must be replaced.

use std::collections::BTreeMap;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_nats::jetstream::{self, kv};
use futures_util::StreamExt;
use galata_broker::streams::{
    ALGOS_BUCKET, CONVICTION_BUCKET, EXEC_BUCKET, STRATEGIES_BUCKET, WATCHLIST_BUCKET,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The buckets whose every change is kept here; `EXEC`, the execution halts
/// (`add-hyperliquid-algo-execution`), so a halt outlives the broker's volume;
/// `CONVICTION`, each instrument's hand-set signal (`conviction-signal`).
pub const BUCKETS: [&str; 5] = [
    ALGOS_BUCKET,
    STRATEGIES_BUCKET,
    WATCHLIST_BUCKET,
    EXEC_BUCKET,
    CONVICTION_BUCKET,
];

/// The field of an algo record that never reaches a line.
const DIGEST: &str = "token_sha256";

/// How long a bus call at start may take.
const ASK: Duration = Duration::from_secs(10);

/// One change, as a line holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Line {
    /// Its place in the file: one above the line before.
    pub seq: u64,
    /// The bucket's key.
    pub key: String,
    /// The value after the change; `None` where the key was deleted.
    pub value: Option<Value>,
    /// The client that made it.
    pub client: String,
    /// When, in micros.
    pub at_micros: i64,
    /// Written at the first start, from what the bucket held then.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub seeded: bool,
    /// This line says the line of this `seq` was never applied to the bucket.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub aborted: Option<u64>,
}

/// A bucket's file name.
pub fn file_of(bucket: &str) -> String {
    format!("{}.jsonl", bucket.to_ascii_lowercase())
}

/// What a line may hold of a value: never an algo record's digest.
pub fn scrubbed(bucket: &str, value: Value) -> Value {
    match (bucket, value) {
        (ALGOS_BUCKET, Value::Object(mut map)) => {
            map.remove(DIGEST);
            Value::Object(map)
        }
        (_, value) => value,
    }
}

/// **The state folder, open for appends.** Shared by every handler.
#[derive(Debug, Clone)]
pub struct StateLog {
    dir: PathBuf,
    /// The next `seq` of each bucket's file; one append at a time.
    next: Arc<Mutex<BTreeMap<String, u64>>>,
}

impl StateLog {
    /// **Open the state folder**: it must exist, be a folder, and be readable
    /// by its owner alone. Never created: a folder that is not there is a
    /// deployment step not taken.
    pub fn open(dir: &Path) -> Result<StateLog, String> {
        let meta = std::fs::metadata(dir).map_err(|_| {
            format!(
                "no state folder at {}: mkdir -m 700 it — galata-markets keeps every change to the \
                 algo records, the strategy overrides and the watchlist there",
                dir.display()
            )
        })?;
        if !meta.is_dir() {
            return Err(format!("{} is not a folder", dir.display()));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                return Err(format!(
                    "the state folder {} is mode {mode:o}: it must be readable by its owner alone \
                     (chmod 700)",
                    dir.display()
                ));
            }
        }
        let mut next = BTreeMap::new();
        for bucket in BUCKETS {
            let last = read(dir, bucket)?.last().map_or(0, |l| l.seq);
            next.insert(bucket.to_string(), last + 1);
        }
        Ok(StateLog {
            dir: dir.to_path_buf(),
            next: Arc::new(Mutex::new(next)),
        })
    }

    /// The folder.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn write(&self, bucket: &str, make: impl FnOnce(u64) -> Line) -> Result<u64, String> {
        let mut next = self.next.lock().unwrap_or_else(|p| p.into_inner());
        let seq = *next.get(bucket).unwrap_or(&1);
        let line = make(seq);
        let mut text = serde_json::to_string(&line).expect("a line serialises");
        text.push('\n');
        let path = self.dir.join(file_of(bucket));
        let failed = |e: std::io::Error| format!("{} could not be written: {e}", path.display());
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .map_err(failed)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
        }
        file.write_all(text.as_bytes()).map_err(failed)?;
        file.sync_all().map_err(failed)?;
        next.insert(bucket.to_string(), seq + 1);
        Ok(seq)
    }

    /// **Keep one change before it is made**: its `seq`, to abort it with if
    /// the bucket refuses it.
    pub fn change(
        &self,
        bucket: &str,
        key: &str,
        value: Option<Value>,
        client: &str,
    ) -> Result<u64, String> {
        self.write(bucket, |seq| Line {
            seq,
            key: key.to_string(),
            value: value.map(|v| scrubbed(bucket, v)),
            client: client.to_string(),
            at_micros: crate::now_micros(),
            seeded: false,
            aborted: None,
        })
    }

    /// Say the change kept as `seq` was never applied.
    pub fn abort(&self, bucket: &str, key: &str, seq: u64, client: &str) {
        let written = self.write(bucket, |next| Line {
            seq: next,
            key: key.to_string(),
            value: None,
            client: client.to_string(),
            at_micros: crate::now_micros(),
            seeded: false,
            aborted: Some(seq),
        });
        if let Err(e) = written {
            tracing::error!(bucket, key, seq, error = %e, "a change not applied could not be marked so");
        }
    }

    fn seed(&self, bucket: &str, key: &str, value: Value) -> Result<u64, String> {
        self.write(bucket, |seq| Line {
            seq,
            key: key.to_string(),
            value: Some(scrubbed(bucket, value)),
            client: "galata-markets".into(),
            at_micros: crate::now_micros(),
            seeded: true,
            aborted: None,
        })
    }
}

/// **Keep one change before the bucket is written**, where a state folder is
/// open: the `seq` to abort it with, or `None` with no folder (a test).
pub fn before(
    markets: &crate::Markets,
    bucket: &str,
    key: &str,
    value: Option<&[u8]>,
    client: &str,
) -> Result<Option<u64>, String> {
    let Some(log) = &markets.state else {
        return Ok(None);
    };
    let value = value.map(|b| serde_json::from_slice(b).unwrap_or(Value::Null));
    log.change(bucket, key, value, client)
        .map(Some)
        .map_err(|e| format!("the change was not recorded, so it was not made: {e}"))
}

/// The bucket refused the change kept as `seq`: say so in its file.
pub fn failed(markets: &crate::Markets, bucket: &str, key: &str, seq: Option<u64>, client: &str) {
    if let (Some(log), Some(seq)) = (&markets.state, seq) {
        log.abort(bucket, key, seq, client);
    }
}

/// Every line of a bucket's file, in order; none where it has no file.
pub fn read(dir: &Path, bucket: &str) -> Result<Vec<Line>, String> {
    let path = dir.join(file_of(bucket));
    let file = match File::open(&path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(format!("{} could not be read: {e}", path.display())),
    };
    let mut lines = Vec::new();
    for (n, text) in BufReader::new(file).lines().enumerate() {
        let text = text.map_err(|e| format!("{} could not be read: {e}", path.display()))?;
        if text.trim().is_empty() {
            continue;
        }
        lines.push(
            serde_json::from_str(&text)
                .map_err(|e| format!("{} line {} is not a change: {e}", path.display(), n + 1))?,
        );
    }
    Ok(lines)
}

/// **Each key's last value**, the aborted changes and what aborted them left
/// out; a key whose last change deleted it is absent.
pub fn last_values(lines: &[Line]) -> BTreeMap<String, Value> {
    let aborted: std::collections::BTreeSet<u64> = lines.iter().filter_map(|l| l.aborted).collect();
    let mut out = BTreeMap::new();
    for line in lines
        .iter()
        .filter(|l| l.aborted.is_none() && !aborted.contains(&l.seq))
    {
        match &line.value {
            Some(v) => {
                out.insert(line.key.clone(), v.clone());
            }
            None => {
                out.remove(&line.key);
            }
        }
    }
    out
}

/// What the start made of the state.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Sync {
    /// Lines seeded, by bucket.
    pub seeded: BTreeMap<String, usize>,
    /// Keys rebuilt into empty buckets, by bucket.
    pub rebuilt: BTreeMap<String, usize>,
    /// `<bucket>/<key>` whose bucket value differs from its last line.
    pub differing: Vec<String>,
    /// Why the start could not compare, where it could not.
    pub failed: Option<String>,
}

async fn bucket_values(store: &kv::Store) -> Result<BTreeMap<String, Value>, String> {
    let mut out = BTreeMap::new();
    let mut keys = store.keys().await.map_err(|e| e.to_string())?;
    while let Some(key) = keys.next().await {
        let key = key.map_err(|e| e.to_string())?;
        if let Some(bytes) = store.get(&key).await.map_err(|e| e.to_string())?
            && let Ok(v) = serde_json::from_slice::<Value>(&bytes)
        {
            out.insert(key, v);
        }
    }
    Ok(out)
}

/// **The start's sync** (`bus-state-export`): seed what was kept before the
/// export, rebuild empty buckets, and say what differs, overwriting neither.
pub async fn sync(client: &async_nats::Client, log: &StateLog) -> Sync {
    match tokio::time::timeout(ASK * 6, sync_inner(client, log)).await {
        Ok(Ok(s)) => s,
        Ok(Err(e)) => Sync {
            failed: Some(e),
            ..Sync::default()
        },
        Err(_) => Sync {
            failed: Some("the bus did not answer in time".into()),
            ..Sync::default()
        },
    }
}

async fn sync_inner(client: &async_nats::Client, log: &StateLog) -> Result<Sync, String> {
    let js = jetstream::new(client.clone());
    let mut stores = BTreeMap::new();
    let mut held = BTreeMap::new();
    let mut kept = BTreeMap::new();
    for bucket in BUCKETS {
        let store = js
            .get_key_value(bucket)
            .await
            .map_err(|e| format!("{bucket}: {e}"))?;
        held.insert(bucket, bucket_values(&store).await?);
        kept.insert(bucket, read(log.dir(), bucket)?);
        stores.insert(bucket, store);
    }
    let mut out = Sync::default();
    let all_empty = held.values().all(BTreeMap::is_empty);
    let any_kept = kept.values().any(|l| !l.is_empty());
    if all_empty && any_kept {
        // A new broker volume: the files are the state.
        for bucket in BUCKETS {
            let values = last_values(&kept[bucket]);
            for (key, mut value) in values.clone() {
                if bucket == ALGOS_BUCKET
                    && let Value::Object(map) = &mut value
                {
                    // No digest was kept: no token is this algo's until the
                    // operator gives it a new one.
                    map.insert(DIGEST.into(), Value::String(String::new()));
                }
                stores[bucket]
                    .put(&key, serde_json::to_vec(&value).expect("serialises").into())
                    .await
                    .map_err(|e| format!("{bucket}/{key} could not be rebuilt: {e}"))?;
            }
            out.rebuilt.insert(bucket.to_string(), values.len());
        }
        tracing::warn!(rebuilt = ?out.rebuilt, "the broker's buckets were empty and are rebuilt from the state folder; each algo's token must be replaced");
        return Ok(out);
    }
    for bucket in BUCKETS {
        if kept[bucket].is_empty() {
            for (key, value) in &held[bucket] {
                log.seed(bucket, key, value.clone())?;
            }
            if !held[bucket].is_empty() {
                out.seeded.insert(bucket.to_string(), held[bucket].len());
            }
            continue;
        }
        let last = last_values(&kept[bucket]);
        let keys: std::collections::BTreeSet<&String> =
            last.keys().chain(held[bucket].keys()).collect();
        for key in keys {
            let on_bus = held[bucket].get(key).map(|v| scrubbed(bucket, v.clone()));
            if on_bus.as_ref() != last.get(key) {
                out.differing.push(format!("{bucket}/{key}"));
            }
        }
    }
    if !out.differing.is_empty() {
        tracing::warn!(differing = ?out.differing, "the state folder and the broker's buckets differ; neither is overwritten");
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn dir() -> tempfile::TempDir {
        let d = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
        }
        d
    }

    #[test]
    fn a_folder_others_can_read_or_none_at_all_is_refused() {
        let d = tempfile::tempdir().unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(d.path(), std::fs::Permissions::from_mode(0o755)).unwrap();
            let e = StateLog::open(d.path()).unwrap_err();
            assert!(e.contains("mode 755"), "{e}");
        }
        let e = StateLog::open(&d.path().join("absent")).unwrap_err();
        assert!(e.contains("mkdir -m 700"), "{e}");
    }

    #[test]
    fn each_change_is_one_line_in_order_and_an_algo_digest_is_never_written() {
        let d = dir();
        let log = StateLog::open(d.path()).unwrap();
        let a = log
            .change(
                ALGOS_BUCKET,
                "a1",
                Some(json!({"strategy": "s1", "token_sha256": "ab"})),
                "operator",
            )
            .unwrap();
        let b = log.change(ALGOS_BUCKET, "a1", None, "operator").unwrap();
        assert_eq!((a, b), (1, 2));
        let text = std::fs::read_to_string(d.path().join("algos.jsonl")).unwrap();
        assert_eq!(text.lines().count(), 2);
        assert!(
            !text.contains("token_sha256") && !text.contains("\"ab\""),
            "{text}"
        );
        let reopened = StateLog::open(d.path()).unwrap();
        assert_eq!(
            reopened
                .change(ALGOS_BUCKET, "a2", Some(json!({})), "operator")
                .unwrap(),
            3,
            "seq goes on"
        );
    }

    #[test]
    fn an_aborted_change_and_a_deletion_leave_their_keys_as_they_were() {
        let d = dir();
        let log = StateLog::open(d.path()).unwrap();
        log.change(
            STRATEGIES_BUCKET,
            "k1",
            Some(json!({"strategy": "trend"})),
            "op",
        )
        .unwrap();
        let s = log
            .change(
                STRATEGIES_BUCKET,
                "k1",
                Some(json!({"strategy": "x"})),
                "op",
            )
            .unwrap();
        log.abort(STRATEGIES_BUCKET, "k1", s, "op");
        log.change(
            STRATEGIES_BUCKET,
            "k2",
            Some(json!({"strategy": "y"})),
            "op",
        )
        .unwrap();
        log.change(STRATEGIES_BUCKET, "k2", None, "op").unwrap();
        let last = last_values(&read(d.path(), STRATEGIES_BUCKET).unwrap());
        assert_eq!(
            last,
            BTreeMap::from([("k1".to_string(), json!({"strategy": "trend"}))])
        );
    }
}
