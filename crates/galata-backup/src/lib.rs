//! **galata-backup** (`add-state-backup`, design D3): on the backup host, a
//! live copy of the broker's authoritative state.
//!
//! ```text
//!   KV_ALGOS / KV_STRATEGIES / KV_WATCHLIST / ALGO_CHANGES
//!     --durable consumer `backup`--> fetch --> append <stream>.jsonl --> fsync --> ack
//! ```
//!
//! **Once each.** A message is acknowledged only after its line is synced, so
//! a crash between the two hands it again; its stream sequence, at or below
//! the file's last, says it is written already, and it is acknowledged and not
//! written twice. A backup host down for a while resumes where its consumer
//! stopped: the broker remembers.

#![deny(missing_docs)]

#[cfg(feature = "job")]
pub mod job;
#[cfg(feature = "job")]
pub mod restore;

use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use async_nats::jetstream;
use futures_util::StreamExt;
use galata_broker::streams::{BACKED_UP, BACKUP_CONSUMER};
use galata_broker::{GALATA_BACKUP, GALATA_BACKUP_INBOX};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// One message, as a line holds it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Copied {
    /// Its sequence in its stream.
    pub stream_seq: u64,
    /// Its subject: `$KV.<bucket>.<key>` or `algos.changes.<name>`.
    pub subject: String,
    /// `put`, `del` or `purge` for a bucket's key; `put` for a log's message.
    pub operation: String,
    /// When the broker stored it, in micros.
    pub stored_micros: i64,
    /// Its payload, where it is JSON; `null` for a deletion.
    pub payload: Value,
}

/// The file a stream's copy is in.
pub fn file_of(dir: &Path, stream: &str) -> PathBuf {
    dir.join(format!("{}.jsonl", stream.to_ascii_lowercase()))
}

/// The last stream sequence a copy holds; 0 for none.
pub fn last_seq(path: &Path) -> Result<u64, String> {
    let file = match File::open(path) {
        Ok(f) => f,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(format!("{} could not be read: {e}", path.display())),
    };
    let mut last = 0;
    for line in BufReader::new(file).lines() {
        let line = line.map_err(|e| format!("{} could not be read: {e}", path.display()))?;
        if let Ok(c) = serde_json::from_str::<Copied>(&line) {
            last = last.max(c.stream_seq);
        }
    }
    Ok(last)
}

/// Append one line and sync it.
pub fn append(path: &Path, copied: &Copied) -> Result<(), String> {
    let failed = |e: std::io::Error| format!("{} could not be written: {e}", path.display());
    let mut file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(failed)?;
    let mut text = serde_json::to_string(copied).expect("a line serialises");
    text.push('\n');
    file.write_all(text.as_bytes()).map_err(failed)?;
    file.sync_all().map_err(failed)
}

/// Connect as the `backup` identity.
pub async fn connect(url: &str, password: &str) -> Result<async_nats::Client, String> {
    async_nats::ConnectOptions::with_user_and_password(GALATA_BACKUP.into(), password.into())
        .custom_inbox_prefix(GALATA_BACKUP_INBOX)
        .request_timeout(Some(Duration::from_secs(10)))
        .retry_on_initial_connect()
        .connect(url)
        .await
        .map_err(|e| format!("the bus at {url} could not be reached as {GALATA_BACKUP}: {e}"))
}

/// **Copy one stream for good**: fetch, write, sync, acknowledge, a batch at
/// a time, until `stop` or a failure it cannot go past.
pub async fn copy(
    client: async_nats::Client,
    stream: &'static str,
    dir: PathBuf,
) -> Result<(), String> {
    let path = file_of(&dir, stream);
    let mut last = last_seq(&path)?;
    let consumer: jetstream::consumer::PullConsumer = jetstream::new(client)
        .get_stream(stream)
        .await
        .map_err(|e| format!("{stream}: {e}"))?
        .get_consumer(BACKUP_CONSUMER)
        .await
        .map_err(|e| format!("{stream}'s backup consumer: {e}"))?;
    let mut messages = consumer
        .messages()
        .await
        .map_err(|e| format!("{stream}: {e}"))?;
    while let Some(message) = messages.next().await {
        let message = message.map_err(|e| format!("{stream}: {e}"))?;
        let info = message.info().map_err(|e| format!("{stream}: {e}"))?;
        let seq = info.stream_sequence;
        let stored_micros = (info.published.unix_timestamp_nanos() / 1_000) as i64;
        if seq > last {
            let operation = message
                .headers
                .as_ref()
                .and_then(|h| h.get("KV-Operation"))
                .map_or("put".to_string(), |v| v.as_str().to_ascii_lowercase());
            let payload = serde_json::from_slice(&message.payload).unwrap_or(Value::Null);
            append(
                &path,
                &Copied {
                    stream_seq: seq,
                    subject: message.subject.to_string(),
                    operation,
                    stored_micros,
                    payload,
                },
            )?;
            last = seq;
        }
        message
            .ack()
            .await
            .map_err(|e| format!("{stream}: the acknowledgement was not sent: {e}"))?;
    }
    Ok(())
}

/// Every stream the backup host copies, each on a task of its own: the first
/// failure ends the run, for the service manager to start it again.
pub async fn copy_all(client: async_nats::Client, dir: PathBuf) -> Result<(), String> {
    let mut tasks = tokio::task::JoinSet::new();
    for stream in BACKED_UP {
        tasks.spawn(copy(client.clone(), stream, dir.clone()));
    }
    match tasks.join_next().await {
        Some(Ok(Err(e))) => Err(e),
        Some(Err(e)) => Err(e.to_string()),
        _ => Err("a stream's copy ended".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_sequence_is_read_back_from_the_file() {
        let d = tempfile::tempdir().unwrap();
        let path = file_of(d.path(), "KV_ALGOS");
        assert_eq!(last_seq(&path).unwrap(), 0);
        for seq in [3, 7] {
            append(
                &path,
                &Copied {
                    stream_seq: seq,
                    subject: "$KV.ALGOS.a1".into(),
                    operation: "put".into(),
                    stored_micros: 1,
                    payload: Value::Null,
                },
            )
            .unwrap();
        }
        assert_eq!(last_seq(&path).unwrap(), 7);
        assert!(path.ends_with("kv_algos.jsonl"));
    }
}
