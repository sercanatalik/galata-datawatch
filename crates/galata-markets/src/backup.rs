//! **How far the backup host's live copy is behind** (`add-state-backup`,
//! `offsite-backup`): read from the broker's record of each `backup`
//! consumer, every [`POLL`], for the health judge.
//!
//! A bucket is behind from the first poll that finds a change unacknowledged
//! **and** its acknowledgements not moving since; an acknowledgement that
//! moves starts the count again, so a copy that keeps up under a steady flow
//! of changes is never said to be behind. Where no `backup` consumer exists,
//! or none has ever handed the backup host a change, the backup host is not
//! deployed, and nothing is judged: the broker makes the consumers at its
//! start whether or not a backup host will ever read them.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use galata_broker::streams::{BACKED_UP, BACKUP_CONSUMER};
use galata_datawatch::health::CopyLag;

/// How often the consumers are read.
pub const POLL: Duration = Duration::from_secs(30);

/// One consumer, as last read.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Seen {
    lag: CopyLag,
    acknowledged_through: u64,
}

/// The live copy's consumers, as last read; `None` until read, or where none
/// exists.
#[derive(Debug, Clone, Default)]
pub struct CopyWatch(Arc<Mutex<Option<Vec<Seen>>>>);

impl CopyWatch {
    /// What the judge is told.
    pub fn lags(&self) -> Option<Vec<CopyLag>> {
        let seen = self.0.lock().expect("not poisoned");
        seen.as_ref()
            .map(|all| all.iter().map(|s| s.lag.clone()).collect())
    }

    fn previous(&self, stream: &str) -> Option<Seen> {
        let seen = self.0.lock().expect("not poisoned");
        seen.as_ref()?
            .iter()
            .find(|s| s.lag.stream == stream)
            .cloned()
    }

    fn set(&self, all: Option<Vec<Seen>>) {
        *self.0.lock().expect("not poisoned") = all;
    }
}

/// **One reading against the last**: since when the copy has stood behind.
fn advance(
    previous: Option<&Seen>,
    stream: &str,
    unacknowledged: u64,
    acknowledged_through: u64,
    now: i64,
) -> Seen {
    let behind_since_micros = if unacknowledged == 0 {
        None
    } else {
        match previous {
            Some(p) if p.acknowledged_through == acknowledged_through => {
                p.lag.behind_since_micros.or(Some(now))
            }
            _ => Some(now),
        }
    };
    Seen {
        lag: CopyLag {
            stream: stream.to_string(),
            unacknowledged,
            behind_since_micros,
        },
        acknowledged_through,
    }
}

/// Read each consumer once.
pub async fn read(js: &async_nats::jetstream::Context, watch: &CopyWatch) {
    let now = crate::now_micros();
    let mut all = Vec::new();
    let mut ever_read = false;
    for stream in BACKED_UP {
        let Ok(handle) = js.get_stream(stream).await else {
            continue;
        };
        let Ok(info) = handle.consumer_info(BACKUP_CONSUMER).await else {
            continue;
        };
        ever_read |= info.delivered.stream_sequence > 0;
        let unacknowledged = info.num_pending + info.num_ack_pending as u64;
        all.push(advance(
            watch.previous(stream).as_ref(),
            stream,
            unacknowledged,
            info.ack_floor.stream_sequence,
            now,
        ));
    }
    watch.set((ever_read && !all.is_empty()).then_some(all));
}

/// Follow the consumers for as long as galata-markets runs.
pub async fn follow(client: async_nats::Client, watch: CopyWatch) {
    let js = async_nats::jetstream::new(client);
    loop {
        read(&js, &watch).await;
        tokio::time::sleep(POLL).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn behind_counts_from_when_acknowledgements_stopped_moving() {
        let first = advance(None, "KV_ALGOS", 1, 10, 100);
        assert_eq!(first.lag.behind_since_micros, Some(100));
        // Still stuck: the count goes on from the first reading.
        let stuck = advance(Some(&first), "KV_ALGOS", 2, 10, 200);
        assert_eq!(stuck.lag.behind_since_micros, Some(100));
        // Acknowledgements moved, with more to come: counted afresh.
        let moving = advance(Some(&stuck), "KV_ALGOS", 1, 12, 300);
        assert_eq!(moving.lag.behind_since_micros, Some(300));
        // Caught up.
        let caught = advance(Some(&moving), "KV_ALGOS", 0, 13, 400);
        assert_eq!(caught.lag.behind_since_micros, None);
    }
}
