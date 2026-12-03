//! **How far the backup host's live copy is behind** (`add-state-backup`,
//! `offsite-backup`): read from the broker's record of each `backup`
//! consumer, every [`POLL`], for the health judge.
//!
//! A bucket is behind from the first poll that finds a change unacknowledged
//! **and** its acknowledgements not moving since; an acknowledgement that
//! moves starts the count again, so a copy that keeps up under a steady flow
//! of changes is never said to be behind. **A restart forgets nothing**: with
//! no earlier reading, the count starts from the broker's own record, when
//! the oldest unacknowledged change was written or the copy last
//! acknowledged, whichever is later; it once started afresh, and a restart of
//! galata-markets read as a recovery and then the same finding again.
//! Where no `backup` consumer exists,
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
/// `recorded` is the broker's answer, used where there is no last reading.
fn advance(
    previous: Option<&Seen>,
    stream: &str,
    unacknowledged: u64,
    acknowledged_through: u64,
    now: i64,
    recorded: Option<i64>,
) -> Seen {
    let behind_since_micros = if unacknowledged == 0 {
        None
    } else {
        match previous {
            Some(p) if p.acknowledged_through == acknowledged_through => {
                p.lag.behind_since_micros.or(Some(now))
            }
            Some(_) => Some(now),
            None => Some(recorded.unwrap_or(now)),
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
        let previous = watch.previous(stream);
        let recorded = if previous.is_none() && unacknowledged > 0 {
            behind_from(&handle, &info).await
        } else {
            None
        };
        all.push(advance(
            previous.as_ref(),
            stream,
            unacknowledged,
            info.ack_floor.stream_sequence,
            now,
            recorded,
        ));
    }
    watch.set((ever_read && !all.is_empty()).then_some(all));
}

/// **Since when the broker's record says the copy has stood behind**: the
/// later of when the oldest unacknowledged change was written and when the
/// copy last acknowledged. `None` where the change is no longer kept (a
/// bucket's history replaced it), and the reading then counts from now.
async fn behind_from(
    stream: &async_nats::jetstream::stream::Stream,
    info: &async_nats::jetstream::consumer::Info,
) -> Option<i64> {
    let micros = |t: time::OffsetDateTime| i64::try_from(t.unix_timestamp_nanos() / 1_000).ok();
    let oldest = stream
        .get_raw_message(info.ack_floor.stream_sequence + 1)
        .await
        .ok()?;
    let written = micros(oldest.time)?;
    let acknowledged = info.ack_floor.last_active.and_then(micros);
    Some(acknowledged.map_or(written, |a| a.max(written)))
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
        let first = advance(None, "KV_ALGOS", 1, 10, 100, None);
        assert_eq!(first.lag.behind_since_micros, Some(100));
        // Still stuck: the count goes on from the first reading.
        let stuck = advance(Some(&first), "KV_ALGOS", 2, 10, 200, None);
        assert_eq!(stuck.lag.behind_since_micros, Some(100));
        // Acknowledgements moved, with more to come: counted afresh.
        let moving = advance(Some(&stuck), "KV_ALGOS", 1, 12, 300, None);
        assert_eq!(moving.lag.behind_since_micros, Some(300));
        // Caught up.
        let caught = advance(Some(&moving), "KV_ALGOS", 0, 13, 400, None);
        assert_eq!(caught.lag.behind_since_micros, None);
    }

    #[test]
    fn a_first_reading_counts_from_the_brokers_record() {
        // 2026-12-03: galata-markets restarted with a change two hours
        // unacknowledged; counting from the restart said the copy recovered.
        let restarted = advance(None, "KV_WATCHLIST", 1, 10, 9_000, Some(1_000));
        assert_eq!(restarted.lag.behind_since_micros, Some(1_000));
        // A later reading keeps it; the record is asked only once.
        let later = advance(Some(&restarted), "KV_WATCHLIST", 1, 10, 9_500, Some(5));
        assert_eq!(later.lag.behind_since_micros, Some(1_000));
        // No record (the change no longer kept): from now, as before.
        let unrecorded = advance(None, "KV_WATCHLIST", 1, 10, 9_000, None);
        assert_eq!(unrecorded.lag.behind_since_micros, Some(9_000));
        // Nothing unacknowledged: not behind, whatever the record.
        let none = advance(None, "KV_WATCHLIST", 0, 10, 9_000, Some(1_000));
        assert_eq!(none.lag.behind_since_micros, None);
    }
}
