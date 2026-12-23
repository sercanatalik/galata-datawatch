//! **Following the shared watchlist** (`venue-instrument-set`, design D3): what
//! a venue's capture follows is its pinned declaration and the watchlist's
//! entries for it.
//!
//! ```text
//!   changes ──▶ Follow::apply ──▶ entries ──(settled 2 s)──▶ decide ──▶ followed
//!                                                  ▲
//!                         the venue's own listings ┘   pinned · limit
//! ```
//!
//! **Pure**: what is followed is decided here from what is known, and the loop
//! ([`crate::capture::run`]) does the rebuild and the handover. An entry is
//! followed only when the venue's own latest listing shows it active — never
//! on the strength of galata-markets having accepted it — because an unlisted
//! coin makes one venue hang up on every subscription at once.

use std::collections::BTreeMap;

use galata_wire::watchlist::{Change, Contract, Entry, Listing, MAIN_DEX};

use crate::config::InstrumentDecl;

/// How long changes settle before they are acted on: a burst of adds — a
/// desk copying its list — costs one handover, not one each.
pub const SETTLE_MICROS: i64 = 2_000_000;

/// Why an entry is not followed, in plain words.
pub mod reason {
    /// The venue's listing of its part has not been read yet.
    pub const LISTING_UNREAD: &str = "the venue's listing of it has not been read yet";
    /// The venue does not list it.
    pub const NOT_LISTED: &str = "not listed by the venue";
    /// The venue lists it inactive.
    pub const INACTIVE: &str = "listed by the venue as inactive";
    /// Following it would pass the venue's own limit.
    pub const OVER_LIMIT: &str = "over the venue's own subscription limit";
}

/// What this venue's capture knows of the watchlist.
#[derive(Debug, Default)]
pub struct Follow {
    /// Every entry for the venue, by key.
    entries: BTreeMap<String, Entry>,
    /// Keys whose value is not an entry, and why.
    malformed: BTreeMap<String, String>,
    /// Whether a snapshot has been had: until then only the pinned set is
    /// followed, and status says the watchlist is unread.
    read: bool,
    /// Why the watch is down, while it is.
    lost: Option<String>,
    /// When the next decision is due, after a change settles.
    due_micros: Option<i64>,
}

impl Follow {
    /// Take one change from the watch. A change makes a decision due
    /// [`SETTLE_MICROS`] after `now_micros`, unless one is already due.
    pub fn apply(&mut self, change: Change, now_micros: i64) {
        match change {
            Change::Snapshot(entries) => {
                self.entries = entries.into_iter().map(|e| (e.key(), e)).collect();
                self.malformed.clear();
                self.read = true;
                self.lost = None;
            }
            Change::Put(entry) => {
                self.malformed.remove(&entry.key());
                self.entries.insert(entry.key(), entry);
            }
            Change::Delete(key) => {
                self.entries.remove(&key);
                self.malformed.remove(&key);
            }
            Change::Malformed { key, reason } => {
                self.entries.remove(&key);
                self.malformed.insert(key, reason);
            }
            // **Not a removal.** What is followed stays until a snapshot says
            // otherwise; nothing is due.
            Change::Lost(why) => {
                self.lost = Some(why);
                return;
            }
        }
        self.due_micros.get_or_insert(now_micros + SETTLE_MICROS);
    }

    /// Take a change and make the decision due **now**, not after settling:
    /// the snapshot a start waited for, decided before anything connects.
    pub fn apply_now(&mut self, change: Change, now_micros: i64) {
        self.apply(change, now_micros);
        self.due_micros = Some(now_micros);
    }

    /// Make a decision due now: the venue's listing changed, so an entry not
    /// listed before may be now.
    pub fn listing_changed(&mut self, now_micros: i64) {
        if self.read {
            self.due_micros.get_or_insert(now_micros);
        }
    }

    /// Whether a decision is due at `now_micros`; taking it clears it.
    pub fn take_due(&mut self, now_micros: i64) -> bool {
        match self.due_micros {
            Some(due) if now_micros >= due => {
                self.due_micros = None;
                true
            }
            _ => false,
        }
    }

    /// Whether a snapshot has been had.
    pub fn is_read(&self) -> bool {
        self.read
    }

    /// Why the watch is down, while it is.
    pub fn lost(&self) -> Option<&str> {
        self.lost.as_deref()
    }

    /// Every entry, by key.
    pub fn entries(&self) -> impl Iterator<Item = &Entry> {
        self.entries.values()
    }

    /// Keys whose value is not an entry, and why.
    pub fn malformed(&self) -> impl Iterator<Item = (&String, &String)> {
        self.malformed.iter()
    }
}

/// What to follow, and why the rest is not.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Decision {
    /// The entries to follow beside the pinned set, in key order.
    pub followed: Vec<InstrumentDecl>,
    /// Each entry not followed, by key, and why.
    pub not_followed: BTreeMap<String, String>,
}

/// The venue's own limit, in subscriptions, and what one instrument costs.
#[derive(Debug, Clone, Copy)]
pub struct Limit {
    /// The venue's limit.
    pub subscriptions: usize,
    /// One instrument's cost.
    pub per_instrument: usize,
}

/// The instrument an entry declares: its ticker and, where it has one, its dex.
pub fn decl_of(entry: &Entry) -> InstrumentDecl {
    InstrumentDecl {
        ticker: entry.ticker.clone(),
        dex: entry.dex.clone(),
        contract: None,
        decimals: None,
    }
}

/// The listing part an entry is listed under: its underlying for an option,
/// its dex — `main` for the main one — otherwise.
pub fn part_of(entry: &Entry) -> String {
    match &entry.contract {
        Contract::Option(terms) => terms.underlying.clone(),
        Contract::Perpetual => entry.dex.clone().unwrap_or_else(|| MAIN_DEX.to_string()),
    }
}

/// **Decide what to follow** beside the pinned set: each entry the venue's own
/// latest listing shows active, not already pinned, while the venue's limit
/// allows, in key order.
pub fn decide(
    pinned: &[InstrumentDecl],
    follow: &Follow,
    listed: &BTreeMap<String, Listing>,
    limit: Option<Limit>,
) -> Decision {
    let mut decision = Decision::default();
    let mut count = pinned.len();
    for (key, entry) in &follow.entries {
        let decl = decl_of(entry);
        if pinned
            .iter()
            .any(|p| p.ticker == decl.ticker && p.dex == decl.dex)
        {
            continue;
        }
        let Some(listing) = listed.get(&part_of(entry)) else {
            decision
                .not_followed
                .insert(key.clone(), reason::LISTING_UNREAD.into());
            continue;
        };
        match listing
            .instruments
            .iter()
            .find(|i| i.ticker == entry.ticker)
        {
            None => {
                decision
                    .not_followed
                    .insert(key.clone(), reason::NOT_LISTED.into());
                continue;
            }
            Some(listed) if !listed.active => {
                decision
                    .not_followed
                    .insert(key.clone(), reason::INACTIVE.into());
                continue;
            }
            Some(_) => {}
        }
        if let Some(limit) = limit
            && (count + 1) * limit.per_instrument.max(1) > limit.subscriptions
        {
            decision
                .not_followed
                .insert(key.clone(), reason::OVER_LIMIT.into());
            continue;
        }
        count += 1;
        decision.followed.push(decl);
    }
    for (key, why) in &follow.malformed {
        decision
            .not_followed
            .insert(key.clone(), format!("not an entry: {why}"));
    }
    decision
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::watchlist::{Listed, OptionTerms, Right};

    fn perp(dex: Option<&str>, ticker: &str) -> Entry {
        Entry {
            venue: "hyperliquid".into(),
            dex: dex.map(str::to_string),
            ticker: ticker.into(),
            venue_name: ticker.into(),
            contract: Contract::Perpetual,
            added_at_micros: 1,
            added_by: "operator".into(),
        }
    }

    fn listing(part: &str, listed: &[(&str, bool)]) -> Listing {
        Listing {
            venue: "hyperliquid".into(),
            part: part.into(),
            dex: (part != MAIN_DEX).then(|| part.to_string()),
            read_at_micros: 0,
            refresh_secs: 300,
            quote: None,
            instruments: listed
                .iter()
                .map(|(t, active)| Listed {
                    name: t.to_string(),
                    ticker: t.to_string(),
                    contract: Contract::Perpetual,
                    active: *active,
                })
                .collect(),
        }
    }

    fn pinned(t: &str) -> InstrumentDecl {
        InstrumentDecl {
            ticker: t.into(),
            dex: None,
            contract: None,
            decimals: None,
        }
    }

    fn followed(entries: Vec<Entry>) -> Follow {
        let mut f = Follow::default();
        f.apply(Change::Snapshot(entries), 0);
        f
    }

    fn listed() -> BTreeMap<String, Listing> {
        BTreeMap::from([
            (
                "main".into(),
                listing("main", &[("BTC", true), ("SOL", true), ("OLD", false)]),
            ),
            ("xyz".into(), listing("xyz", &[("NVDA", true)])),
        ])
    }

    #[test]
    fn an_entry_listed_active_is_followed_and_a_pinned_one_once() {
        let f = followed(vec![
            perp(None, "BTC"),
            perp(Some("xyz"), "NVDA"),
            perp(None, "SOL"),
        ]);
        let d = decide(&[pinned("BTC")], &f, &listed(), None);
        let tickers: Vec<_> = d.followed.iter().map(|d| d.ticker.as_str()).collect();
        assert_eq!(tickers, ["SOL", "NVDA"], "key order, BTC already pinned");
        assert!(d.not_followed.is_empty());
    }

    #[test]
    fn an_entry_the_venue_does_not_list_or_lists_inactive_is_not_followed() {
        let f = followed(vec![
            perp(None, "FOO"),
            perp(None, "OLD"),
            perp(Some("abc"), "X"),
        ]);
        let d = decide(&[], &f, &listed(), None);
        assert!(d.followed.is_empty());
        assert_eq!(d.not_followed["hyperliquid.main.FOO"], reason::NOT_LISTED);
        assert_eq!(d.not_followed["hyperliquid.main.OLD"], reason::INACTIVE);
        assert_eq!(d.not_followed["hyperliquid.abc.X"], reason::LISTING_UNREAD);
    }

    #[test]
    fn past_the_venues_limit_an_entry_is_not_followed() {
        let f = followed(vec![perp(None, "SOL"), perp(Some("xyz"), "NVDA")]);
        let limit = Limit {
            subscriptions: 6,
            per_instrument: 3,
        };
        let d = decide(&[pinned("BTC")], &f, &listed(), Some(limit));
        assert_eq!(d.followed.len(), 1, "BTC and one more fill six");
        assert_eq!(d.not_followed.len(), 1);
        assert!(d.not_followed.values().all(|r| r == reason::OVER_LIMIT));
    }

    #[test]
    fn an_option_is_checked_against_its_underlyings_listing() {
        let option = Entry {
            venue: "derive-xyz".into(),
            dex: None,
            ticker: "BTC-20261225-60000-P".into(),
            venue_name: "BTC-20261225-60000-P".into(),
            contract: Contract::Option(OptionTerms {
                underlying: "BTC".into(),
                strike: "60000".into(),
                expiry_micros: 1,
                right: Right::Put,
            }),
            added_at_micros: 1,
            added_by: "controlboard".into(),
        };
        let f = followed(vec![option]);
        let listed = BTreeMap::from([(
            "BTC".to_string(),
            listing("BTC", &[("BTC-20261225-60000-P", true)]),
        )]);
        let d = decide(&[], &f, &listed, None);
        assert_eq!(d.followed[0].ticker, "BTC-20261225-60000-P");
    }

    #[test]
    fn changes_settle_before_a_decision_and_a_lost_watch_removes_nothing() {
        let mut f = Follow::default();
        assert!(!f.is_read());
        f.apply(Change::Snapshot(vec![perp(None, "SOL")]), 0);
        assert!(!f.take_due(SETTLE_MICROS - 1));
        f.apply(Change::Put(perp(None, "BTC")), 1_000_000);
        assert!(f.take_due(SETTLE_MICROS), "one decision for the burst");
        assert!(!f.take_due(SETTLE_MICROS + 1));

        f.apply(Change::Lost("the broker went away".into()), 10_000_000);
        assert_eq!(f.lost(), Some("the broker went away"));
        assert_eq!(f.entries().count(), 2, "a lost watch is not a removal");
        assert!(!f.take_due(100_000_000));

        f.apply(Change::Snapshot(vec![perp(None, "BTC")]), 20_000_000);
        assert_eq!(f.lost(), None);
        assert_eq!(f.entries().count(), 1, "a snapshot is the whole list");
        f.apply(
            Change::Malformed {
                key: "hyperliquid.main.X".into(),
                reason: "bad".into(),
            },
            21_000_000,
        );
        let d = decide(&[], &f, &listed(), None);
        assert!(d.not_followed["hyperliquid.main.X"].contains("not an entry"));
    }
}
