//! The shared watchlist and the venues' listings (`dynamic-watchlist-on-bus`):
//! what is watched, what a venue lists that could be, and how each is named on
//! the bus.
//!
//! ```text
//!   $KV.WATCHLIST.<venue>.<dex>.<name>   one entry, written by galata-markets
//!   listings.<venue>.<part>              what a venue lists, by its capture
//!   listings.<venue>.spot-pairs          its spot pairs, by its capture
//! ```
//!
//! A venue's spot pairs are a [`SpotListing`], not a [`Listing`]
//! (`summary-algo-windows-usd-trades`): a reader of listings that predates
//! them cannot parse one as a listing, so never takes a pair for a
//! perpetual.
//!
//! `<dex>` is `main` for a venue's main dex and for a venue with no dexes.
//! `<name>` is the venue's own name for the instrument. Every venue's names
//! fit a key as they are: Derive spells a fractional strike `0_15`, and a
//! builder dex's `xyz:` prefix is the key's dex, not part of its name.
//!
//! **A strike is a decimal as printed**, never a binary float: it is carried as
//! a string and checked to be a decimal, and a venue name is composed from it
//! digit by digit.

use serde::{Deserialize, Serialize};

/// The dex part of a key for a venue's main dex, or a venue with none.
pub const MAIN_DEX: &str = "main";

/// The key of one watchlist entry: `<venue>.<dex>.<name>`.
pub fn key(venue: &str, dex: Option<&str>, name: &str) -> String {
    format!("{venue}.{}.{name}", dex.unwrap_or(MAIN_DEX))
}

/// A key's venue, dex (`None` for the main one) and name, or `None` for a key
/// not of that shape.
pub fn parse_key(key: &str) -> Option<(&str, Option<&str>, &str)> {
    let mut parts = key.splitn(3, '.');
    let venue = parts.next().filter(|s| !s.is_empty())?;
    let dex = parts.next().filter(|s| !s.is_empty())?;
    let name = parts.next().filter(|s| !s.is_empty())?;
    Some((venue, (dex != MAIN_DEX).then_some(dex), name))
}

/// The subject a venue's listing of one part is published on.
pub fn listing_subject(venue: &str, part: &str) -> String {
    format!("listings.{venue}.{part}")
}

/// Call or put.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Right {
    /// A call.
    Call,
    /// A put.
    Put,
}

impl Right {
    /// The letter a venue name ends with.
    pub fn letter(self) -> char {
        match self {
            Right::Call => 'C',
            Right::Put => 'P',
        }
    }
}

/// An option's terms.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptionTerms {
    /// The underlying, as the venue names its currency: `BTC`.
    pub underlying: String,
    /// The strike, as the venue printed it: `60000`, `0.15`.
    pub strike: String,
    /// The expiry time the venue states, in microseconds since the epoch.
    pub expiry_micros: i64,
    /// Call or put.
    pub right: Right,
}

/// What kind of instrument.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Contract {
    /// A perpetual.
    Perpetual,
    /// An option, with its terms.
    Option(OptionTerms),
}

/// One instrument a venue lists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listed {
    /// The venue's own name: `xyz:NVDA`, `BTC-20261225-60000-P`.
    pub name: String,
    /// galata's ticker: the bare coin for a perpetual, the venue's name for an
    /// option.
    pub ticker: String,
    /// What it is.
    #[serde(flatten)]
    pub contract: Contract,
    /// Whether the venue lists it as active.
    pub active: bool,
}

/// What a venue lists in one part — a dex, or an underlying — as its capture
/// last read it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Listing {
    /// The venue.
    pub venue: String,
    /// The dex (`main` for the main one) or the underlying.
    pub part: String,
    /// The dex, where the part is one that is not the main dex.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// What every perpetual of the part is quoted and settled in, where the
    /// venue states a currency known here. Absent from an older listing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quote: Option<String>,
    /// When the venue was read, in microseconds since the epoch.
    pub read_at_micros: i64,
    /// How often it is read again, in seconds.
    pub refresh_secs: u64,
    /// Every instrument listed there.
    pub instruments: Vec<Listed>,
}

impl Listing {
    /// Whether it is older than twice its refresh interval at `now_micros`:
    /// one missed refresh is allowed for, two are not.
    pub fn is_stale(&self, now_micros: i64) -> bool {
        let allowed = i64::try_from(self.refresh_secs)
            .unwrap_or(i64::MAX / 2_000_000)
            .saturating_mul(2_000_000);
        now_micros.saturating_sub(self.read_at_micros) > allowed
    }
}

/// The listing part a venue's spot pairs are published under. Not a dex's
/// name: a dex's is letters and digits only.
pub const SPOT_PAIRS_PART: &str = "spot-pairs";

/// One spot pair a venue lists.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpotPair {
    /// The venue's own name: `@107`, `PURR/USDC`.
    pub name: String,
    /// The base token's name: `HYPE`.
    pub base: String,
    /// The quote token's name: `USDC`.
    pub quote: String,
    /// Whether the venue lists it as active.
    pub active: bool,
    /// Its mark, as the venue printed it; absent where the venue states none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark: Option<String>,
}

/// Every spot pair a venue lists, with its mark, as its capture last read
/// them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpotListing {
    /// The venue.
    pub venue: String,
    /// When the venue was read, in microseconds since the epoch.
    pub read_at_micros: i64,
    /// How often it is read again, in seconds.
    pub refresh_secs: u64,
    /// Every pair listed.
    pub pairs: Vec<SpotPair>,
}

/// One watchlist entry: the value stored under its [`key`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// The venue.
    pub venue: String,
    /// The dex, where the venue has more than one and it is not the main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// galata's ticker.
    pub ticker: String,
    /// The venue's own name, without a dex prefix.
    pub venue_name: String,
    /// What it is.
    #[serde(flatten)]
    pub contract: Contract,
    /// When it was added, in microseconds since the epoch.
    pub added_at_micros: i64,
    /// The client that added it.
    pub added_by: String,
}

impl Entry {
    /// Its key in the bucket.
    pub fn key(&self) -> String {
        key(&self.venue, self.dex.as_deref(), &self.venue_name)
    }
}

/// What a watcher of the bucket says, in order (`venue-instrument-set`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Change {
    /// Every entry for the venue, as the bucket held them when the watch
    /// began: **the whole list**, so an entry missing from it is gone.
    Snapshot(Vec<Entry>),
    /// An entry was added or replaced.
    Put(Entry),
    /// An entry was removed, by its key.
    Delete(String),
    /// An entry whose value is not one, by its key, and why: never followed.
    Malformed {
        /// Its key.
        key: String,
        /// What was wrong.
        reason: String,
    },
    /// The watch was lost and is being made again. **Not a removal of
    /// anything**: what is followed stays until the next snapshot says
    /// otherwise.
    Lost(String),
}

/// Why a strike is not a decimal a venue name can be composed from.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{0:?} is not a strike: a positive decimal, written in digits with at most one point")]
pub struct BadStrike(pub String);

/// A strike checked to be a positive decimal, digit by digit: `60000`,
/// `0.15`. Trailing zeros after a point are dropped, as a venue prints them.
pub fn strike(text: &str) -> Result<String, BadStrike> {
    let bad = || BadStrike(text.to_string());
    let (whole, frac) = text.split_once('.').unwrap_or((text, ""));
    if whole.is_empty()
        || !whole.bytes().all(|b| b.is_ascii_digit())
        || !frac.bytes().all(|b| b.is_ascii_digit())
        || (text.contains('.') && frac.is_empty())
    {
        return Err(bad());
    }
    let whole = whole.trim_start_matches('0');
    let frac = frac.trim_end_matches('0');
    if whole.is_empty() && frac.is_empty() {
        return Err(bad());
    }
    let whole = if whole.is_empty() { "0" } else { whole };
    Ok(if frac.is_empty() {
        whole.to_string()
    } else {
        format!("{whole}.{frac}")
    })
}

/// Derive's name for an option: `<CCY>-<YYYYMMDD>-<STRIKE>-<C|P>`, a
/// fractional strike's point spelled `_`: `ADA-20261127-0_15-C`.
///
/// `date` is the expiry date as `YYYYMMDD`.
pub fn derive_option_name(
    underlying: &str,
    date: &str,
    strike_text: &str,
    right: Right,
) -> Result<String, BadStrike> {
    let strike = strike(strike_text)?;
    Ok(format!(
        "{underlying}-{date}-{}-{}",
        strike.replace('.', "_"),
        right.letter()
    ))
}

#[cfg(test)]
mod spot_tests {
    use super::*;

    fn spot() -> SpotListing {
        SpotListing {
            venue: "hyperliquid".into(),
            read_at_micros: 7,
            refresh_secs: 300,
            pairs: vec![
                SpotPair {
                    name: "@107".into(),
                    base: "HYPE".into(),
                    quote: "USDC".into(),
                    active: true,
                    mark: Some("69.512".into()),
                },
                SpotPair {
                    name: "@9".into(),
                    base: "ABC".into(),
                    quote: "USDC".into(),
                    active: true,
                    mark: None,
                },
            ],
        }
    }

    #[test]
    fn a_spot_listing_reads_back_as_written_and_a_pair_without_a_mark_states_none() {
        let json = serde_json::to_string(&spot()).unwrap();
        assert!(json.contains(r#""mark":"69.512""#), "{json}");
        assert!(
            !json.contains("null"),
            "an absent mark is left out, never zero: {json}"
        );
        assert_eq!(serde_json::from_str::<SpotListing>(&json).unwrap(), spot());
    }

    #[test]
    fn a_spot_listing_is_never_taken_for_a_listing() {
        let json = serde_json::to_vec(&spot()).unwrap();
        assert!(serde_json::from_slice::<Listing>(&json).is_err());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_names_venue_dex_and_name() {
        assert_eq!(key("hyperliquid", None, "BTC"), "hyperliquid.main.BTC");
        assert_eq!(
            key("hyperliquid", Some("xyz"), "NVDA"),
            "hyperliquid.xyz.NVDA"
        );
        assert_eq!(
            parse_key("derive-xyz.main.ADA-20261127-0_15-C"),
            Some(("derive-xyz", None, "ADA-20261127-0_15-C"))
        );
        assert_eq!(
            parse_key("hyperliquid.xyz.NVDA"),
            Some(("hyperliquid", Some("xyz"), "NVDA"))
        );
        assert_eq!(parse_key("hyperliquid.BTC"), None);
    }

    #[test]
    fn a_fractional_strike_is_spelled_with_an_underscore() {
        assert_eq!(
            derive_option_name("ADA", "20261127", "0.15", Right::Call).unwrap(),
            "ADA-20261127-0_15-C"
        );
        assert_eq!(
            derive_option_name("BTC", "20261225", "60000", Right::Put).unwrap(),
            "BTC-20261225-60000-P"
        );
        assert_eq!(strike("0.150").unwrap(), "0.15");
        assert_eq!(strike("60000.0").unwrap(), "60000");
    }

    #[test]
    fn a_strike_that_is_not_a_decimal_is_refused() {
        for text in ["", "-1", "1e5", "0", "0.0", "1.", ".5", "1,000", "NaN"] {
            assert!(strike(text).is_err(), "{text:?} was accepted");
        }
    }

    #[test]
    fn a_listing_is_stale_past_two_refreshes() {
        let listing = Listing {
            venue: "hyperliquid".into(),
            part: "main".into(),
            dex: None,
            read_at_micros: 0,
            refresh_secs: 300,
            quote: None,
            instruments: Vec::new(),
        };
        assert!(!listing.is_stale(600_000_000));
        assert!(listing.is_stale(600_000_001));
    }

    #[test]
    fn an_option_entry_round_trips_with_its_terms() {
        let entry = Entry {
            venue: "derive-xyz".into(),
            dex: None,
            ticker: "BTC-20261225-60000-P".into(),
            venue_name: "BTC-20261225-60000-P".into(),
            contract: Contract::Option(OptionTerms {
                underlying: "BTC".into(),
                strike: "60000".into(),
                expiry_micros: 1_798_185_600_000_000,
                right: Right::Put,
            }),
            added_at_micros: 1,
            added_by: "controlboard".into(),
        };
        let json = serde_json::to_value(&entry).unwrap();
        assert_eq!(json["kind"], "option");
        assert_eq!(json["strike"], "60000");
        assert_eq!(json["right"], "put");
        let back: Entry = serde_json::from_value(json).unwrap();
        assert_eq!(back, entry);
        assert_eq!(back.key(), "derive-xyz.main.BTC-20261225-60000-P");
    }

    #[test]
    fn a_perpetual_entry_carries_its_dex() {
        let json = serde_json::json!({
            "venue": "hyperliquid", "dex": "xyz", "ticker": "NVDA",
            "venue_name": "NVDA", "kind": "perpetual",
            "added_at_micros": 5, "added_by": "operator"
        });
        let entry: Entry = serde_json::from_value(json).unwrap();
        assert_eq!(entry.contract, Contract::Perpetual);
        assert_eq!(entry.key(), "hyperliquid.xyz.NVDA");
    }
}
