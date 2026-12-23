//! **A round of routine reads** (`execution-gateway`, "A routine read is
//! abandoned when the venue is slow to answer" and "A round of routine reads
//! stops when its time is used").
//!
//! A routine read is a request galata-exec makes to a venue on its own timer,
//! not for a command: the open orders, the key check, margins and the like.
//! Each is awaited inside the one loop that also writes the heartbeat, so a
//! venue slow to answer it holds the heartbeat back. On 2026-12-19 two Derive
//! accounts' open-orders reads, each waiting out the HTTP client's 10 s, held
//! the loop for 20 s and 26 s, and the guard cancelled for a stale heartbeat.
//!
//! A [`Round`] is made when a timer's arm starts. Each read it makes is given
//! [`READ_DEADLINE`] or what is left of [`ROUND_LIMIT`], whichever is less:
//!
//! ```text
//!   round starts            4 s                    8 s
//!   |-- read 1 --------------|                      |
//!   |   answered at 3 s -> Answered                 |
//!   |                 |-- read 2 ----|              |
//!   |                 |  no answer   -> Abandoned   |
//!   |                 |  (stop here; the rest wait) |
//!   |                                               |
//!   a read asked with nothing left           -> Spent (never sent)
//! ```
//!
//! Anything but [`Read::Answered`] ends the round: the arm leaves what is not
//! read yet for its next round, which a [`Cursor`] starts with. With
//! [`crate::bus::HEARTBEAT`] at 5 s, a heartbeat is at most 5 + 8 = 13 s old
//! when written, while the guard's limit is 20 s.
//!
//! A request for a command never goes through a round: commands keep the
//! client's own timeout.

use std::future::Future;
use std::time::Duration;

use tokio::time::Instant;

/// The longest a routine read is waited for.
pub const READ_DEADLINE: Duration = Duration::from_secs(4);

/// The longest the routine reads of one round take together.
pub const ROUND_LIMIT: Duration = Duration::from_secs(8);

/// What a read made in a [`Round`] came to.
#[derive(Debug, PartialEq, Eq)]
pub enum Read<T, E> {
    /// The venue answered in time.
    Answered(T),
    /// The venue answered in time with a failure.
    Failed(E),
    /// The venue did not answer in time: the read was dropped.
    Abandoned,
    /// Nothing was left of the round: the read was not asked.
    Spent,
}

impl<T, E> Read<T, E> {
    /// Whether this read ends its round.
    pub fn ends_round(&self) -> bool {
        !matches!(self, Read::Answered(_))
    }
}

/// One round of a timer's routine reads.
#[derive(Debug)]
pub struct Round {
    started: Instant,
    limit: Duration,
    deadline: Duration,
    abandoned: u64,
}

impl Round {
    /// A round starting now, with the standard limits.
    pub fn start() -> Round {
        Round::with(ROUND_LIMIT, READ_DEADLINE)
    }

    /// A round with other limits, for tests.
    pub fn with(limit: Duration, deadline: Duration) -> Round {
        Round {
            started: Instant::now(),
            limit,
            deadline,
            abandoned: 0,
        }
    }

    /// What is left of the round's time.
    pub fn left(&self) -> Duration {
        self.limit.saturating_sub(self.started.elapsed())
    }

    /// How many reads this round abandoned.
    pub fn abandoned(&self) -> u64 {
        self.abandoned
    }

    /// Await `read` for at most [`READ_DEADLINE`] or what is left of the
    /// round. A read asked with nothing left is never polled.
    pub async fn read<T, E>(&mut self, read: impl Future<Output = Result<T, E>>) -> Read<T, E> {
        let left = self.left();
        if left.is_zero() {
            return Read::Spent;
        }
        match tokio::time::timeout(self.deadline.min(left), read).await {
            Ok(Ok(answer)) => Read::Answered(answer),
            Ok(Err(e)) => Read::Failed(e),
            Err(_) => {
                self.abandoned += 1;
                Read::Abandoned
            }
        }
    }
}

/// **Where a multi-account arm's next round starts.** The next round starts
/// with the accounts this one did not ask; where it asked every one, with the
/// first that got no answer; where every one answered, where this one
/// started. So a venue that is steadily slow does not always cost the same
/// account its read, and a healthy venue sees the same order every round.
#[derive(Debug, Default, Clone)]
pub struct Cursor {
    next: usize,
}

impl Cursor {
    /// The order to read `items` in this round.
    pub fn order<T: Clone>(&self, items: &[T]) -> Vec<T> {
        if items.is_empty() {
            return Vec::new();
        }
        let start = self.next % items.len();
        items[start..]
            .iter()
            .chain(&items[..start])
            .cloned()
            .collect()
    }

    /// Record that this round, in its order over `of` items, asked the first
    /// `asked` and got an answer from the first `answered` of those.
    pub fn done(&mut self, answered: usize, asked: usize, of: usize) {
        if of == 0 {
            self.next = 0;
            return;
        }
        let start = self.next % of;
        let skip = if asked < of {
            asked
        } else if answered < asked {
            answered
        } else {
            0
        };
        self.next = (start + skip) % of;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn answer_after(secs: f64) -> Result<&'static str, String> {
        tokio::time::sleep(Duration::from_secs_f64(secs)).await;
        Ok("answer")
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_within_the_deadline_is_used() {
        let mut round = Round::start();
        assert_eq!(
            round.read(answer_after(3.0)).await,
            Read::Answered("answer")
        );
        assert_eq!(round.abandoned(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_unanswered_after_four_seconds_is_abandoned_at_four() {
        let mut round = Round::start();
        let began = Instant::now();
        assert_eq!(round.read(answer_after(5.0)).await, Read::Abandoned);
        assert_eq!(began.elapsed(), READ_DEADLINE);
        assert_eq!(round.abandoned(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_with_one_second_left_is_abandoned_at_one() {
        let mut round = Round::start();
        tokio::time::sleep(Duration::from_secs(7)).await;
        let began = Instant::now();
        assert_eq!(round.read(answer_after(3.0)).await, Read::Abandoned);
        assert_eq!(began.elapsed(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn a_read_with_nothing_left_is_never_polled() {
        let mut round = Round::start();
        tokio::time::sleep(ROUND_LIMIT).await;
        let polled = std::cell::Cell::new(false);
        let read = async {
            polled.set(true);
            Ok::<_, String>(())
        };
        assert_eq!(round.read(read).await, Read::Spent);
        assert!(!polled.get());
        assert_eq!(round.abandoned(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_answer_is_failed_and_ends_the_round() {
        let mut round = Round::start();
        let read: Read<(), String> = round.read(async { Err("rate limit".to_string()) }).await;
        assert_eq!(read, Read::Failed("rate limit".to_string()));
        assert!(read.ends_round());
        assert_eq!(round.abandoned(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn three_answers_at_three_and_a_half_seconds_fit_two() {
        let mut round = Round::start();
        assert!(matches!(
            round.read(answer_after(3.5)).await,
            Read::Answered(_)
        ));
        assert!(matches!(
            round.read(answer_after(3.5)).await,
            Read::Answered(_)
        ));
        assert_eq!(round.read(answer_after(3.5)).await, Read::Abandoned);
    }

    #[test]
    fn a_cursor_with_every_account_read_keeps_the_order() {
        let mut cursor = Cursor::default();
        let accounts = ["a", "b", "c"];
        assert_eq!(cursor.order(&accounts), ["a", "b", "c"]);
        cursor.done(3, 3, 3);
        assert_eq!(cursor.order(&accounts), ["a", "b", "c"]);
    }

    #[test]
    fn a_round_stopped_after_the_first_starts_the_next_at_the_second() {
        let mut cursor = Cursor::default();
        let accounts = ["a", "b", "c"];
        // The first asked and abandoned, the rest not asked.
        cursor.done(0, 1, 3);
        assert_eq!(cursor.order(&accounts), ["b", "c", "a"]);
        // Nothing asked: the same start.
        cursor.done(0, 0, 3);
        assert_eq!(cursor.order(&accounts), ["b", "c", "a"]);
        // Every one asked, the last abandoned: the next starts with it.
        cursor.done(2, 3, 3);
        assert_eq!(cursor.order(&accounts), ["a", "b", "c"]);
    }

    #[test]
    fn a_cursor_over_nothing_yields_nothing() {
        let mut cursor = Cursor::default();
        assert!(cursor.order::<&str>(&[]).is_empty());
        cursor.done(0, 0, 0);
    }

    /// The constants are tied to the guard's by hand (design, Risks): a
    /// heartbeat written after the longest round, read by a guard one check
    /// period later, is still fresh.
    #[test]
    fn the_longest_round_keeps_the_heartbeat_fresh_for_the_guard() {
        let worst = crate::bus::HEARTBEAT + ROUND_LIMIT + crate::derive_guard::EVERY;
        assert!(worst < Duration::from_secs(crate::config::HEARTBEAT_STALE_SECS));
        assert!(crate::bus::HEARTBEAT + ROUND_LIMIT <= Duration::from_secs(15));
        assert!(READ_DEADLINE <= ROUND_LIMIT);
    }
}
