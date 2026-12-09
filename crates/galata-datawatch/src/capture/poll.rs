//! The poll loop: capture by **asking on a timer**.
//!
//! ```text
//!   ask        sign, request, take the answer
//!   ingest     THE ONE PATH — archive, normalise, emit
//!   bound      a failure is a gap exactly one cadence wide
//!   pace       the declared interval, or a backoff if we were throttled
//! ```
//!
//! **This is where silence is a gap.** A stream cannot tell a quiet market from
//! a dead socket, because nothing happened either way. A poll can: we asked at
//! a known moment, so its failure is an event *we witnessed*, and the interval
//! is exactly the cadence — see [`crate::venue::poll`].

use std::time::Duration;

use galata_wire::{Envelope, Event, Gap, GapCause, Ticker};

use crate::capture::run::{Capture, CaptureError};
use crate::source::Backoff;
use crate::venue::{Cadence, Polled, Transport};

/// Why a poll did not answer.
///
/// **Two, and they are different facts with different remedies.** Being
/// throttled is ours to fix by asking less often; being unreachable is not ours
/// at all and does not improve by waiting longer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Refusal {
    /// The venue said we are asking too often.
    Throttled,
    /// The venue did not answer.
    Unreachable,
}

impl Refusal {
    /// The cause a gap carries.
    pub fn cause(&self) -> GapCause {
        match self {
            Refusal::Throttled => GapCause::Throttled,
            Refusal::Unreachable => GapCause::PollFailed,
        }
    }
}

/// What a run of polls did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Polls {
    /// Polls that answered, **all of which were archived** — including the ones
    /// that returned the same prices as the poll before.
    pub answered: u32,
    /// Polls that did not.
    pub missed: u32,
    /// Gaps published.
    pub gaps: u32,
}

impl Polls {
    /// A line an operator can act on.
    pub fn report(&self) -> String {
        format!(
            "{} answered, {} missed, {} gaps",
            self.answered, self.missed, self.gaps
        )
    }
}

impl Capture {
    /// Poll the venue this capture was wired for, until the token is
    /// cancelled — the ask built from its own [`Transport::Poll`].
    ///
    /// **Venue-free.** Where to ask, what, and what signs it all arrive in the
    /// transport the adapter declared; the one signed `GET` is
    /// [`crate::source::poll::PollSource`].
    pub async fn run_polled(
        &mut self,
        shutdown: tokio_util::sync::CancellationToken,
        about: &[Ticker],
    ) -> Result<Polls, CaptureError> {
        let (rest_url, path, symbols, signer) = match self.venue_transport() {
            Transport::Poll {
                rest_url,
                path,
                symbols,
                signer,
                ..
            } => (rest_url, path, symbols, signer),
            other => {
                return Err(CaptureError::NotAPoll {
                    endpoint: other.endpoint().to_string(),
                });
            }
        };
        let Some(signer) = signer else {
            return Err(CaptureError::Unsigned {
                endpoint: rest_url.to_string(),
            });
        };
        let source = crate::source::poll::PollSource::new(rest_url, path, &symbols, signer);
        self.run_poll(shutdown, about, |at| {
            let source = source.clone();
            async move { source.ask(at).await }
        })
        .await
    }

    /// Poll until the token is cancelled.
    ///
    /// The fetch is a closure, like the walk's — which is not a concession to
    /// testing but what lets a timing rule be asserted at all, without waiting
    /// for real time to pass.
    ///
    /// `about` is the instrument a gap is attributed to; a poll covering many
    /// symbols still has to say *what* was missed, and the venue's answer
    /// covers all of them at once.
    ///
    /// **The fetch returns bytes, not a payload.** Classifying them is the
    /// adapter's, and the moment they arrived is the loop's clock — read after
    /// the answer, because receipt is when bytes arrived, not when we asked.
    pub async fn run_poll<F, Fut>(
        &mut self,
        shutdown: tokio_util::sync::CancellationToken,
        about: &[Ticker],
        fetch: F,
    ) -> Result<Polls, CaptureError>
    where
        F: Fn(i64) -> Fut,
        Fut: std::future::Future<Output = Result<Vec<u8>, Refusal>>,
    {
        let interval = match self.venue_transport() {
            Transport::Poll {
                interval_micros, ..
            } => interval_micros,
            other => {
                return Err(CaptureError::NotAPoll {
                    endpoint: other.endpoint().to_string(),
                });
            }
        };

        let venue = self.venue().clone();
        let mut cadence = Cadence::new(interval);
        let mut backoff = Backoff::default();
        let mut polls = Polls::default();

        while !shutdown.is_cancelled() {
            let now = self.now();
            let mut wait = Duration::from_micros(interval.max(1) as u64);

            match fetch(now).await {
                Ok(bytes) => {
                    let payload = self.classify(&bytes, self.now());
                    // **Archived whether or not it changed.** The record
                    // records arrivals, and *we asked and the venue answered*
                    // is an arrival. Collapsing identical states is a
                    // projection's job, where it is reversible — doing it here
                    // would destroy the difference between *the price did not
                    // move* and *we did not ask*.
                    self.take(payload)?;
                    cadence.answered(now);
                    polls.answered += 1;
                    backoff.reset();
                }
                Err(refusal) => {
                    polls.missed += 1;
                    if let Polled::Missed {
                        from_micros,
                        to_micros,
                        cause,
                    } = cadence.missed(now, refusal.cause())
                    {
                        for ticker in about {
                            self.publish_poll_gap(&venue, ticker, from_micros, to_micros, cause);
                            polls.gaps += 1;
                        }
                    }
                    // **Throttled backs off; unreachable does not.** Asking too
                    // often is ours to fix and gets worse if we keep the rate;
                    // a venue that is down does not improve by waiting longer.
                    //
                    // **Added to the cadence, never instead of it.** The
                    // backoff starts at a quarter second, so replacing a
                    // five-second interval with it would answer a 429 by
                    // asking twenty times faster.
                    if refusal == Refusal::Throttled {
                        wait = wait.saturating_add(backoff.next_wait());
                    }
                }
            }

            let now = self.now();
            self.flush_if_due(now)?;
            self.publish_status_if_due(now);

            tokio::select! {
                _ = shutdown.cancelled() => break,
                _ = tokio::time::sleep(wait) => {}
            }
        }

        self.shutdown()?;
        Ok(polls)
    }

    /// Record the gap, then emit it.
    fn publish_poll_gap(
        &mut self,
        venue: &galata_wire::Venue,
        ticker: &Ticker,
        from_micros: i64,
        to_micros: i64,
        cause: GapCause,
    ) {
        let envelope = Envelope::new(
            venue.clone(),
            ticker.clone(),
            Some(from_micros),
            to_micros,
            Event::Gap(Gap {
                series: galata_wire::Series::Quotes,
                from_micros,
                to_micros,
                cause,
                // This venue trades continuously; a venue with a calendar
                // declares one, and an unknown overstates the loss rather than
                // erasing it.
                clipped: galata_wire::Clipped::Continuous,
                dex: None,
            }),
        );
        if let Err(error) = self.record_generated_event(venue.as_str(), envelope) {
            tracing::warn!(%error, "a poll gap could not be recorded; it is still a fact");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::adapters::rh_crypto;
    use crate::capture::{TestClock, Wiring};
    use crate::sink::testing::RecordingSink;
    use crate::venue::Adapter;
    use std::sync::Arc;

    const SECOND: i64 = 1_000_000;
    const AT: i64 = 1_789_941_180_000_000;

    /// The real adapter, unsigned — these tests drive `run_poll` with their
    /// own fetch, so nothing here asks the venue. This was a test-only
    /// fixture until `poll-a-venue`, which made it the venue's adapter.
    fn polled() -> Box<dyn Adapter> {
        Box::new(
            rh_crypto::RhCrypto::new(rh_crypto::Config {
                tickers: vec!["BTC".into()],
                poll_secs: 5,
                credential: None,
            })
            .unwrap(),
        )
    }

    struct Fixture {
        capture: Capture,
        clock: Arc<TestClock>,
        sink: Arc<RecordingSink>,
        _root: tempfile::TempDir,
    }

    fn fixture() -> Fixture {
        fixture_with(polled())
    }

    fn fixture_with(adapter: Box<dyn Adapter>) -> Fixture {
        let root = tempfile::tempdir().unwrap();
        let clock = Arc::new(TestClock::at(AT));
        let sink = Arc::new(RecordingSink::default());
        let capture = Capture::new(Wiring {
            adapter,
            sink: sink.clone(),
            clock: clock.clone(),
            archive_root: root.path().join("archive"),
            status_dir: root.path().join("status"),
            flush_secs: 1,
            status_secs: 1,
            declared: Vec::new(),
            clipped: galata_wire::Clipped::Continuous,
            config_hash: "test".into(),
            staging: None,
        });
        Fixture {
            capture,
            clock,
            sink,
            _root: root,
        }
    }

    /// The same two prices, every time.
    fn unchanged() -> Vec<u8> {
        br#"{"results":[{"symbol":"BTC-USD",
             "bid_inclusive_of_sell_spread":"81190.50",
             "ask_inclusive_of_buy_spread":"81235.50"}]}"#
            .to_vec()
    }

    /// Stop after `n` polls, so a loop under a test clock terminates.
    fn after(
        n: usize,
    ) -> (
        tokio_util::sync::CancellationToken,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        (
            tokio_util::sync::CancellationToken::new(),
            Arc::new(std::sync::atomic::AtomicUsize::new(n)),
        )
    }

    // `start_paused` auto-advances tokio's timer, so a five-second cadence
    // costs no wall-clock time. Without it these tests took fifteen seconds
    // between them, which is a test suite that people start skipping.
    #[tokio::test(start_paused = true)]
    async fn an_unchanged_answer_is_still_archived() {
        // The record records ARRIVALS. Collapsing identical states here would
        // destroy the difference between "the price did not move" and "we did
        // not ask" — which is the difference the bounded gap exists to keep.
        let mut f = fixture();
        let (shutdown, left) = after(3);
        let stop = shutdown.clone();

        let polls = f
            .capture
            .run_poll(shutdown, &[Ticker::new("BTC").unwrap()], |at| {
                let _ = at;
                let payload = unchanged();
                if left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) <= 1 {
                    stop.cancel();
                }
                async move { Ok(payload) }
            })
            .await
            .unwrap();

        assert_eq!(polls.answered, 3, "an identical answer was skipped");
        assert_eq!(polls.gaps, 0);
        // All three reached the sink as quotes.
        assert_eq!(f.sink.emitted().len(), 3);
    }

    // `start_paused` auto-advances tokio's timer, so a five-second cadence
    // costs no wall-clock time. Without it these tests took fifteen seconds
    // between them, which is a test suite that people start skipping.
    #[tokio::test(start_paused = true)]
    async fn consecutive_failures_are_one_widening_gap() {
        // Not one gap per failure. Three claims where there is one fact would
        // make a consumer count an outage three times.
        let mut f = fixture();
        let clock = f.clock.clone();
        let (shutdown, left) = after(4);
        let stop = shutdown.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        f.capture
            .run_poll(shutdown, &[Ticker::new("BTC").unwrap()], |at| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = at;
                let payload = unchanged();
                clock.advance(5 * SECOND);
                if left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) <= 1 {
                    stop.cancel();
                }
                async move {
                    if n == 0 {
                        Ok(payload)
                    } else {
                        Err(Refusal::Unreachable)
                    }
                }
            })
            .await
            .unwrap();

        let gaps: Vec<&Envelope> = f
            .sink
            .emitted()
            .iter()
            .filter(|e| matches!(e.event, Event::Gap(_)))
            .cloned()
            .collect::<Vec<_>>()
            .leak()
            .iter()
            .collect();
        assert!(!gaps.is_empty(), "no gap was published");

        // Each successive gap starts at the same place and ends later — one
        // fact widening, rather than three separate ones.
        let spans: Vec<(i64, i64)> = gaps
            .iter()
            .filter_map(|e| match &e.event {
                Event::Gap(g) => Some((g.from_micros, g.to_micros)),
                _ => None,
            })
            .collect();
        assert!(
            spans
                .windows(2)
                .all(|w| w[0].0 == w[1].0 && w[1].1 > w[0].1),
            "gaps did not widen from one origin: {spans:?}"
        );
    }

    // `start_paused` auto-advances tokio's timer, so a five-second cadence
    // costs no wall-clock time. Without it these tests took fifteen seconds
    // between them, which is a test suite that people start skipping.
    #[tokio::test(start_paused = true)]
    async fn a_gap_is_durable_before_it_is_emitted() {
        // A gap that reached the sink and not the disk is exactly the evidence
        // an outage erases.
        let mut f = fixture();
        let clock = f.clock.clone();
        let (shutdown, left) = after(2);
        let stop = shutdown.clone();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));

        f.capture
            .run_poll(shutdown, &[Ticker::new("BTC").unwrap()], |at| {
                let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _ = at;
                let payload = unchanged();
                clock.advance(5 * SECOND);
                if left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) <= 1 {
                    stop.cancel();
                }
                async move {
                    if n == 0 {
                        Ok(payload)
                    } else {
                        Err(Refusal::Unreachable)
                    }
                }
            })
            .await
            .unwrap();

        // The gap is in the record, not only on the wire.
        let gaps = f._root.path().join("archive/venue=rh-crypto/kind=gaps");
        assert!(gaps.is_dir(), "the gap never reached the record");
    }

    #[tokio::test(start_paused = true)]
    async fn a_throttled_poll_never_asks_faster_than_its_cadence() {
        // A 429 must slow the loop down. The backoff's first wait is shorter
        // than the cadence, so it can only ever be added to it.
        let mut f = fixture();
        let (shutdown, left) = after(5);
        let stop = shutdown.clone();
        let asked = Arc::new(std::sync::Mutex::new(Vec::new()));

        f.capture
            .run_poll(shutdown, &[Ticker::new("BTC").unwrap()], |_| {
                asked.lock().unwrap().push(tokio::time::Instant::now());
                if left.fetch_sub(1, std::sync::atomic::Ordering::SeqCst) <= 1 {
                    stop.cancel();
                }
                async { Err(Refusal::Throttled) }
            })
            .await
            .unwrap();

        let asked = asked.lock().unwrap();
        let interval = match f.capture.venue_transport() {
            Transport::Poll {
                interval_micros, ..
            } => std::time::Duration::from_micros(interval_micros as u64),
            other => panic!("{other:?}"),
        };
        assert_eq!(asked.len(), 5);
        for pair in asked.windows(2) {
            let between = pair[1] - pair[0];
            assert!(
                between > interval,
                "asked again after {between:?}, cadence {interval:?}"
            );
        }
        // And it grows: the last wait is longer than the first.
        assert!(asked[4] - asked[3] > asked[1] - asked[0]);
    }

    #[test]
    fn throttling_and_unreachability_carry_different_causes() {
        // One is ours to fix by asking less often; the other is not ours at
        // all. A consumer must be able to tell them apart.
        assert_eq!(Refusal::Throttled.cause(), GapCause::Throttled);
        assert_eq!(Refusal::Unreachable.cause(), GapCause::PollFailed);
        assert_ne!(Refusal::Throttled.cause(), Refusal::Unreachable.cause());
    }

    // `start_paused` auto-advances tokio's timer, so a five-second cadence
    // costs no wall-clock time. Without it these tests took fifteen seconds
    // between them, which is a test suite that people start skipping.
    #[tokio::test(start_paused = true)]
    async fn a_streaming_venue_is_refused_by_name() {
        let root = tempfile::tempdir().unwrap();
        let mut capture = Capture::new(Wiring {
            adapter: crate::adapters::build(crate::adapters::AdapterConfig::Hyperliquid(
                crate::adapters::hyperliquid::Config {
                    market: crate::adapters::hyperliquid::Market::Mainnet,
                    instruments: vec![crate::adapters::hyperliquid::Instrument::main("BTC")],
                    candle_interval: "1m".into(),
                },
            ))
            .unwrap(),
            sink: Arc::new(RecordingSink::default()),
            clock: Arc::new(TestClock::at(AT)),
            archive_root: root.path().join("archive"),
            status_dir: root.path().join("status"),
            flush_secs: 1,
            status_secs: 1,
            declared: Vec::new(),
            clipped: galata_wire::Clipped::Continuous,
            config_hash: "test".into(),
            staging: None,
        });
        let error = capture
            .run_poll(tokio_util::sync::CancellationToken::new(), &[], |_| async {
                Err(Refusal::Unreachable)
            })
            .await
            .unwrap_err();
        assert!(matches!(error, CaptureError::NotAPoll { .. }), "{error}");
    }

    /// rh-crypto, signed, asking the local stand-in rather than the venue.
    fn signed_reaching(url: &'static str) -> Box<dyn Adapter> {
        use base64::Engine;
        let seed = base64::engine::general_purpose::STANDARD.encode([7u8; 32]);
        Box::new(
            rh_crypto::RhCrypto::new(rh_crypto::Config {
                tickers: vec!["BTC".into(), "ETH".into()],
                poll_secs: 1,
                credential: Some(Arc::new(
                    rh_crypto::sign::Credential::new("API-KEY", &seed).unwrap(),
                )),
            })
            .unwrap()
            .reaching(url),
        )
    }

    /// Cancel once the stand-in has been asked `n` times.
    fn stop_after_asked(
        asked: Arc<std::sync::Mutex<Vec<rh_crypto::adapter::stand_in::Asked>>>,
        n: usize,
    ) -> tokio_util::sync::CancellationToken {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let stop = shutdown.clone();
        tokio::spawn(async move {
            while asked.lock().unwrap().len() < n {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            }
            // Past the answer's handling, not merely its arrival.
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            stop.cancel();
        });
        shutdown
    }

    #[tokio::test]
    async fn an_answered_poll_is_archived_through_the_one_path() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (url, asked) =
            rh_crypto::adapter::stand_in::serve(200, rh_crypto::adapter::stand_in::ANSWER).await;
        let mut f = fixture_with(signed_reaching(url));
        let shutdown = stop_after_asked(asked.clone(), 1);
        let about = [Ticker::new("BTC").unwrap(), Ticker::new("ETH").unwrap()];

        let polls = f.capture.run_polled(shutdown, &about).await.unwrap();

        assert!(polls.answered >= 1, "{}", polls.report());
        let quoted: std::collections::BTreeSet<String> = f
            .sink
            .emitted()
            .iter()
            .filter(|e| matches!(e.event, Event::Quote(_)))
            .filter_map(|e| e.ticker().map(|t| t.as_str().to_string()))
            .collect();
        assert_eq!(
            quoted,
            ["BTC", "ETH"].iter().map(|s| s.to_string()).collect(),
            "one answer, both instruments, through the one path"
        );
    }

    #[tokio::test]
    async fn a_throttled_answer_is_a_throttled_gap() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        // Answered once, then throttled: a gap is dated from the last durable
        // receipt, so a first poll that fails has nothing to bound it from —
        // the restart gap at boot covers that time instead.
        let (url, asked) = rh_crypto::adapter::stand_in::serve_script(&[
            (200, rh_crypto::adapter::stand_in::ANSWER),
            (429, "slow down"),
        ])
        .await;
        let mut f = fixture_with(signed_reaching(url));
        // The loop's clock is a test clock, frozen unless moved; a gap is the
        // time between the last answer and the failure, so time must pass.
        let clock = f.clock.clone();
        let watched = asked.clone();
        tokio::spawn(async move {
            while watched.lock().unwrap().is_empty() {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            clock.advance_secs(2);
        });
        let shutdown = stop_after_asked(asked, 2);

        let polls = f
            .capture
            .run_polled(shutdown, &[Ticker::new("BTC").unwrap()])
            .await
            .unwrap();

        assert!(polls.missed >= 1 && polls.gaps >= 1, "{}", polls.report());
        assert!(
            f.sink.emitted().iter().any(|e| matches!(
                &e.event,
                Event::Gap(g) if g.cause == GapCause::Throttled
            )),
            "the gap does not say it was throttled"
        );
    }

    #[tokio::test]
    async fn a_poll_with_no_signer_refuses_before_asking() {
        let (url, asked) = rh_crypto::adapter::stand_in::serve(200, "{}").await;
        let _ = url;
        let mut f = fixture();
        let refused = f
            .capture
            .run_polled(
                tokio_util::sync::CancellationToken::new(),
                &[Ticker::new("BTC").unwrap()],
            )
            .await;
        assert!(
            matches!(refused, Err(CaptureError::Unsigned { .. })),
            "{refused:?}"
        );
        assert!(
            asked.lock().unwrap().is_empty(),
            "an unsigned request was sent"
        );
    }

    #[tokio::test]
    async fn a_polled_archive_rebuilds_with_no_credential() {
        // What the scheduled lane does nightly: rebuild the tape from what the
        // poll archived, with an adapter built by `for_replay` — no signer, no
        // key, nothing that could ask.
        let _ = rustls::crypto::ring::default_provider().install_default();
        let (url, asked) =
            rh_crypto::adapter::stand_in::serve(200, rh_crypto::adapter::stand_in::ANSWER).await;
        let mut f = fixture_with(signed_reaching(url));
        let shutdown = stop_after_asked(asked, 1);
        let about = [Ticker::new("BTC").unwrap(), Ticker::new("ETH").unwrap()];
        f.capture.run_polled(shutdown, &about).await.unwrap();

        let replay = rh_crypto::RhCrypto::new(rh_crypto::Config {
            tickers: vec!["BTC".into(), "ETH".into()],
            poll_secs: 1,
            credential: None,
        })
        .unwrap();
        let archive = f._root.path().join("archive");
        let tape = f._root.path().join("tape");
        let rebuilt =
            crate::tape::rebuild(&archive, &tape, &replay, None, i64::MIN, i64::MAX).unwrap();
        assert!(rebuilt.rows >= 2, "{}", rebuilt.report());
        assert_eq!(crate::tape::check_layout(&tape), Vec::new());
        let labelled: Vec<String> = galata_segments::partitions(&tape)
            .iter()
            .flat_map(|p| galata_segments::list_segments(p))
            .filter_map(|(_, path)| {
                galata_segments::label(&path, crate::tape::VENUE_LABEL).unwrap()
            })
            .collect();
        assert!(
            !labelled.is_empty() && labelled.iter().all(|v| v == "rh-crypto"),
            "{labelled:?}"
        );
    }
}
