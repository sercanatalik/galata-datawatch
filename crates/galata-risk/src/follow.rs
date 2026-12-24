//! **Held options, followed into capture** (`option-risk`, design D7).
//!
//! Revaluing an option needs its IV and forward, which galata-markets serves
//! only for what capture follows. So on each measurement galata-risk adds to
//! the shared watchlist, through galata-markets, every Derive option the book
//! holds that it has not yet seen accepted. It **never removes an entry**:
//! expired ones stay for the user (`dynamic-watchlist-on-bus`).
//!
//! Watchlist requests use the reference attached to the booking.

use std::collections::BTreeSet;
use std::future::Future;

use serde_json::{Value, json};

use crate::book::{Holding, Leg};
use crate::markets::OPTIONS_VENUE;

/// What an add came to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Added {
    New,
    /// The watchlist already held it.
    Already,
}

/// Request pricing using explicit terms, even for an opaque market identifier.
pub fn ask(h: &Holding) -> Option<Value> {
    let terms = h.option.as_ref()?;
    let expiry = jiff::Timestamp::from_microsecond(terms.expiry_micros).ok()?;
    Some(
        json!({"venue": OPTIONS_VENUE, "underlying":h.underlying.as_ref()?,
        "expiry":expiry.strftime("%Y-%m-%d").to_string(),
        "strike":terms.strike.normalize().to_string(),"right":terms.right}),
    )
}

/// galata-markets' answer to an add: 201 is new, 200 with
/// `already_watched` is already held; anything else is why not.
pub fn added(status: u16, body: &Value) -> Result<Added, String> {
    match status {
        201 => Ok(Added::New),
        200 if body["already_watched"] == json!(true) => Ok(Added::Already),
        _ => Err(format!(
            "the watchlist answered {status}: {}",
            body.as_str()
                .map(str::to_string)
                .unwrap_or_else(|| body.to_string())
        )),
    }
}

/// The options this process has seen the watchlist accept.
#[derive(Debug, Default)]
pub struct Follower {
    accepted: BTreeSet<String>,
}

impl Follower {
    /// Add every held Derive option not yet accepted, through `add`. Returns
    /// each option that could not be added, with why; it is tried again at
    /// the next call. Nothing is ever removed.
    pub async fn follow<F, Fut>(&mut self, holdings: &[Holding], add: F) -> Vec<(String, String)>
    where
        F: Fn(Value) -> Fut,
        Fut: Future<Output = Result<Added, String>>,
    {
        let mut failed = Vec::new();
        let held: std::collections::BTreeMap<&str, &Holding> = holdings
            .iter()
            .filter(|h| h.leg == Leg::Option && h.venue == OPTIONS_VENUE)
            .map(|h| (h.instrument.as_str(), h))
            .collect();
        for (name, h) in held {
            if self.accepted.contains(name) {
                continue;
            }
            let Some(body) = ask(h) else {
                failed.push((name.to_string(), "missing option terms".to_string()));
                continue;
            };
            match add(body).await {
                Ok(_) => {
                    self.accepted.insert(name.to_string());
                }
                Err(why) => failed.push((name.to_string(), why)),
            }
        }
        failed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    fn option(name: &str) -> Holding {
        Holding {
            venue: OPTIONS_VENUE.into(),
            account: "sub1".into(),
            instrument: name.into(),
            underlying: Some("ETH".into()),
            option: Some(galata_wire::booking::OptionTerms {
                strike: 2200.into(),
                right: galata_wire::booking::Right::Call,
                expiry_micros: "2026-12-25T08:00:00Z"
                    .parse::<jiff::Timestamp>()
                    .unwrap()
                    .as_microsecond(),
            }),
            leg: Leg::Option,
            amount: -1.0,
            delta: Some(0.3),
            ..Default::default()
        }
    }

    #[test]
    fn an_add_uses_terms_even_with_an_opaque_name() {
        assert_eq!(
            ask(&option("opaque")),
            Some(
                json!({"venue": "derive-xyz", "underlying": "ETH", "expiry": "2026-12-25", "strike": "2200", "right": "call"})
            )
        );
        let mut h = option("opaque");
        h.option.as_mut().unwrap().strike = "0.15".parse().unwrap();
        assert_eq!(ask(&h).unwrap()["strike"], "0.15");
        h.option = None;
        assert_eq!(ask(&h), None);
    }

    #[test]
    fn the_watchlists_answer() {
        assert_eq!(
            added(201, &json!({"already_watched": false})),
            Ok(Added::New)
        );
        assert_eq!(
            added(200, &json!({"already_watched": true})),
            Ok(Added::Already)
        );
        let why = added(422, &json!("ETH-20261225-2250-C is not listed")).unwrap_err();
        assert!(why.contains("422") && why.contains("not listed"), "{why}");
    }

    /// A canned galata-markets: answers each add as `answer` does, counting.
    struct Canned {
        asked: Mutex<Vec<Value>>,
    }

    impl Canned {
        fn new() -> Canned {
            Canned {
                asked: Mutex::new(Vec::new()),
            }
        }

        async fn add(&self, body: Value, answer: Result<Added, String>) -> Result<Added, String> {
            self.asked.lock().unwrap().push(body);
            answer
        }

        fn count(&self) -> usize {
            self.asked.lock().unwrap().len()
        }
    }

    #[tokio::test]
    async fn a_new_position_is_added_once_across_two_measurements() {
        let markets = Canned::new();
        let mut f = Follower::default();
        let book = [option("ETH-20261225-2200-C")];
        assert!(
            f.follow(&book, |b| markets.add(b, Ok(Added::New)))
                .await
                .is_empty()
        );
        assert!(
            f.follow(&book, |b| markets.add(b, Ok(Added::New)))
                .await
                .is_empty()
        );
        assert_eq!(markets.count(), 1);
        assert_eq!(markets.asked.lock().unwrap()[0]["underlying"], "ETH");
    }

    #[tokio::test]
    async fn already_watched_counts_as_accepted() {
        let markets = Canned::new();
        let mut f = Follower::default();
        let book = [option("BTC-20261225-60000-P")];
        f.follow(&book, |b| markets.add(b, Ok(Added::Already)))
            .await;
        f.follow(&book, |b| markets.add(b, Ok(Added::Already)))
            .await;
        assert_eq!(markets.count(), 1);
    }

    #[tokio::test]
    async fn a_refused_add_is_named_and_tried_again() {
        let markets = Canned::new();
        let mut f = Follower::default();
        let book = [option("ETH-20261225-2200-C")];
        let failed = f
            .follow(&book, |b| {
                markets.add(b, Err("the watchlist answered 503: no bus".into()))
            })
            .await;
        assert_eq!(
            failed,
            vec![(
                "ETH-20261225-2200-C".to_string(),
                "the watchlist answered 503: no bus".to_string()
            )]
        );
        assert!(
            f.follow(&book, |b| markets.add(b, Ok(Added::New)))
                .await
                .is_empty()
        );
        assert_eq!(markets.count(), 2);
    }

    #[tokio::test]
    async fn a_closed_position_is_never_removed() {
        let markets = Canned::new();
        let mut f = Follower::default();
        f.follow(&[option("ETH-20261225-2200-C")], |b| {
            markets.add(b, Ok(Added::New))
        })
        .await;
        // The position closes: nothing is asked of the watchlist at all, and
        // the follower has no way to remove.
        assert!(
            f.follow(&[], |b| markets.add(b, Ok(Added::New)))
                .await
                .is_empty()
        );
        assert_eq!(markets.count(), 1);
    }

    #[tokio::test]
    async fn perpetuals_and_other_venues_are_not_followed() {
        let markets = Canned::new();
        let mut f = Follower::default();
        let perp = Holding {
            leg: Leg::Perp,
            ..option("ETH-PERP")
        };
        let hl = Holding {
            venue: "hyperliquid".into(),
            ..option("ETH-20261225-2200-C")
        };
        f.follow(&[perp, hl], |b| markets.add(b, Ok(Added::New)))
            .await;
        assert_eq!(markets.count(), 0);
    }
}
