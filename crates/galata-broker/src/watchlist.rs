//! **Watching the shared watchlist** (`dynamic-watchlist-on-bus`, design D3):
//! one venue's entries in the bucket, first as the whole list, then each
//! change, as [`Change`]s.
//!
//! ```text
//!   open(venue)   the bucket's info, a count of the venue's keys, and an
//!                 ordered watch of them with history: the latest per key
//!   next()        Snapshot(every entry) once, then Put / Delete / Malformed
//! ```
//!
//! **The snapshot is known complete without a clock.** A key's latest value
//! arrives with how many are still pending; the snapshot ends at the one with
//! none pending, or at once where the venue has no key at all — which the
//! stream's per-subject count says before the watch begins. This crate spawns
//! nothing and takes no runtime, so retrying a lost watch is the caller's.
//!
//! Read-only: the identity this connects as may watch the bucket and is
//! refused writing it ([`crate::grants`]).

use futures_util::StreamExt;
use galata_wire::watchlist::{Change, Entry};

use crate::{BrokerIdentity, ConnectRefusal};

/// One venue's watch of the watchlist.
pub struct WatchlistWatch {
    // Held so the connection lives as long as the watch.
    _client: async_nats::Client,
    watch: async_nats::jetstream::kv::Watch,
    /// The snapshot being gathered, until it is complete.
    gathering: Option<Vec<Entry>>,
    /// Set once the snapshot has been handed out.
    snapshot_ready: Option<Vec<Entry>>,
    prefix: String,
}

impl std::fmt::Debug for WatchlistWatch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WatchlistWatch")
            .field("prefix", &self.prefix)
            .finish_non_exhaustive()
    }
}

/// Why the watch could not be opened or went on.
#[derive(Debug, thiserror::Error)]
#[error("the watchlist could not be watched: {0}")]
pub struct WatchError(pub String);

impl WatchlistWatch {
    /// Connect as `identity`, on `inbox` — the one prefix its grants let it
    /// hear on — and watch `venue`'s keys.
    pub async fn open(
        addr: &str,
        identity: &BrokerIdentity,
        inbox: &str,
        venue: &str,
    ) -> Result<WatchlistWatch, WatchOpenError> {
        let client = async_nats::ConnectOptions::with_user_and_password(
            identity.user.clone(),
            identity.password.clone(),
        )
        .custom_inbox_prefix(inbox)
        .connection_timeout(std::time::Duration::from_secs(2))
        .connect(addr)
        .await
        .map_err(|e| WatchOpenError::Connect(ConnectRefusal::classify(addr, identity, &e)))?;
        let jetstream = async_nats::jetstream::new(client.clone());
        let failed = |e: &dyn std::fmt::Display| WatchOpenError::Watch(WatchError(e.to_string()));
        let kv = jetstream
            .get_key_value(crate::streams::WATCHLIST_BUCKET)
            .await
            .map_err(|e| failed(&e))?;
        let prefix = format!("{venue}.");
        // How many of the venue's keys the bucket holds, before the watch: a
        // venue with none has an empty snapshot now, and one with some has it
        // complete at the key with nothing pending after it.
        let filter = format!("$KV.{}.{venue}.>", crate::streams::WATCHLIST_BUCKET);
        let stream = jetstream
            .get_stream(crate::streams::WATCHLIST_STREAM)
            .await
            .map_err(|e| failed(&e))?;
        let keys = {
            let mut subjects = stream
                .info_with_subjects(filter)
                .await
                .map_err(|e| failed(&e))?;
            let mut count = 0usize;
            while let Some(subject) = subjects.next().await {
                subject.map_err(|e| failed(&e))?;
                count += 1;
            }
            count
        };
        let watch = kv
            .watch_with_history(format!("{venue}.>"))
            .await
            .map_err(|e| failed(&e))?;
        let (gathering, snapshot_ready) = if keys == 0 {
            (None, Some(Vec::new()))
        } else {
            (Some(Vec::new()), None)
        };
        Ok(WatchlistWatch {
            _client: client,
            watch,
            gathering,
            snapshot_ready,
            prefix,
        })
    }

    /// The next change, or `None` once the watch has ended — which is the
    /// caller's to open again.
    pub async fn next(&mut self) -> Option<Change> {
        if let Some(snapshot) = self.snapshot_ready.take() {
            return Some(Change::Snapshot(snapshot));
        }
        loop {
            let entry = match self.watch.next().await? {
                Ok(entry) => entry,
                Err(e) => return Some(Change::Lost(e.to_string())),
            };
            let key = entry.key.clone();
            let change = match entry.operation {
                async_nats::jetstream::kv::Operation::Put => {
                    match serde_json::from_slice::<Entry>(&entry.value) {
                        Ok(value) if value.key() == key && key.starts_with(&self.prefix) => {
                            Some(value)
                        }
                        Ok(value) => {
                            return Some(Change::Malformed {
                                reason: format!("its value names another key, {}", value.key()),
                                key,
                            });
                        }
                        Err(e) => {
                            return Some(Change::Malformed {
                                key,
                                reason: e.to_string(),
                            });
                        }
                    }
                }
                async_nats::jetstream::kv::Operation::Delete
                | async_nats::jetstream::kv::Operation::Purge => None,
            };
            match &mut self.gathering {
                // Within the snapshot: deleted keys are simply absent from it.
                Some(gathered) => {
                    if let Some(value) = change {
                        gathered.push(value);
                    }
                    if entry.delta == 0 {
                        let whole = std::mem::take(gathered);
                        self.gathering = None;
                        return Some(Change::Snapshot(whole));
                    }
                }
                None => {
                    return Some(match change {
                        Some(value) => Change::Put(value),
                        None => Change::Delete(key),
                    });
                }
            }
        }
    }
}

/// Why a watch would not open.
#[derive(Debug, thiserror::Error)]
pub enum WatchOpenError {
    /// The broker refused the identity or did not answer.
    #[error(transparent)]
    Connect(ConnectRefusal),
    /// Connected, and the bucket could not be watched.
    #[error(transparent)]
    Watch(WatchError),
}

impl WatchOpenError {
    /// Whether it will never fix itself: the identity was refused.
    pub fn is_fatal(&self) -> bool {
        matches!(self, WatchOpenError::Connect(refusal) if refusal.is_fatal())
    }
}
