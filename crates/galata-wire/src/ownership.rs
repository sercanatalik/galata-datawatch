//! **Which algo owns an instrument on an algo account**
//! (`resync-algo-to-venue`, design D1).
//!
//! ```text
//!   the algos' records, one account
//!        |
//!        v
//!   an instrument in exactly one algo's scope  --> that algo's strategy
//!   in none, or in two or more                 --> owned by none
//! ```
//!
//! galata-exec's strategy window and galata-markets' drill-down both ask
//! this, so that a trade no algo placed, in an instrument one algo trades,
//! is that algo's in both. An algo owns whether it is enabled, disabled or
//! paused: its book must be right for its next start.
//!
//! An instrument is named as a scope entry names it: by its venue and
//! galata's ticker. The dex is not part of the name, as it is not when an
//! order is matched against a scope.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

/// One algo, as far as ownership asks: where it trades and what.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Algo<'a> {
    /// The strategy its orders are under.
    pub strategy: &'a str,
    /// The venue of the account it trades on.
    pub venue: &'a str,
    /// That account's alias.
    pub alias: &'a str,
    /// Its scope: each entry's venue and ticker. A chain, which names no one
    /// instrument, has an empty ticker and owns nothing.
    pub scope: Vec<(&'a str, &'a str)>,
}

/// **Each owned ticker's strategy** on `venue`'s account `alias`: the
/// tickers exactly one of `algos` on that account has in its scope.
pub fn owned<'a>(
    algos: impl IntoIterator<Item = Algo<'a>>,
    venue: &str,
    alias: &str,
) -> BTreeMap<String, String> {
    let mut by: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for algo in algos {
        if algo.venue != venue || algo.alias != alias {
            continue;
        }
        for (v, ticker) in &algo.scope {
            if *v == venue && !ticker.is_empty() {
                by.entry(ticker).or_default().insert(algo.strategy);
            }
        }
    }
    by.into_iter()
        .filter(|(_, strategies)| strategies.len() == 1)
        .filter_map(|(ticker, strategies)| {
            Some((
                ticker.to_string(),
                strategies.into_iter().next()?.to_string(),
            ))
        })
        .collect()
}

/// [`owned`], of the records as the algos bucket holds them. A record kept
/// before accounts named a venue reads as `paper`, as it does everywhere.
pub fn owned_of_records<'a>(
    records: impl IntoIterator<Item = &'a Value>,
    venue: &str,
    alias: &str,
) -> BTreeMap<String, String> {
    owned(
        records.into_iter().filter_map(|r| {
            Some(Algo {
                strategy: r["strategy"].as_str()?,
                venue: r["venue"].as_str().unwrap_or("paper"),
                alias: r["alias"].as_str()?,
                scope: r["scope"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|e| {
                        Some((e["venue"].as_str()?, e["ticker"].as_str().unwrap_or("")))
                    })
                    .collect(),
            })
        }),
        venue,
        alias,
    )
}

/// galata's ticker of a venue coin name: `xyz:GOLD` is `GOLD`.
pub fn ticker_of(coin: &str) -> &str {
    coin.rsplit_once(':').map_or(coin, |(_, ticker)| ticker)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn algo<'a>(strategy: &'a str, alias: &'a str, tickers: &[&'a str]) -> Algo<'a> {
        Algo {
            strategy,
            venue: "hyperliquid",
            alias,
            scope: tickers.iter().map(|t| ("hyperliquid", *t)).collect(),
        }
    }

    #[test]
    fn one_algos_instrument_is_its_own() {
        let owned = owned(
            [
                algo("s1", "acct_s1", &["GOLD", "SOL"]),
                algo("s2", "acct_s1", &["SOL"]),
            ],
            "hyperliquid",
            "acct_s1",
        );
        assert_eq!(owned.get("GOLD").map(String::as_str), Some("s1"));
        assert!(
            !owned.contains_key("SOL"),
            "two algos share it: owned by none"
        );
    }

    #[test]
    fn an_algo_on_another_account_owns_nothing_here() {
        let algos = [
            algo("s1", "acct_s1", &["GOLD"]),
            algo("s2", "acct_s2", &["GOLD"]),
        ];
        let here = owned(algos.clone(), "hyperliquid", "acct_s1");
        assert_eq!(here.get("GOLD").map(String::as_str), Some("s1"));
        assert!(owned(algos, "hyperliquid", "acct_s3").is_empty());
    }

    #[test]
    fn a_disabled_or_paused_record_still_owns() {
        let records = [json!({
            "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s1",
            "enabled": false, "paused": true,
            "scope": [{"venue": "hyperliquid", "ticker": "GOLD", "dex": "xyz"}],
        })];
        let owned = owned_of_records(&records, "hyperliquid", "acct_s1");
        assert_eq!(owned.get("GOLD").map(String::as_str), Some("s1"));
    }

    #[test]
    fn a_chain_another_venues_entry_and_a_paper_record_own_nothing() {
        let records = [
            json!({
                "strategy": "s1", "venue": "hyperliquid", "alias": "acct_s1",
                "scope": [
                    {"venue": "hyperliquid", "chain": "BTC", "max_days": 7},
                    {"venue": "derive-xyz", "ticker": "ETH"},
                ],
            }),
            // Kept before accounts named a venue: a paper account's.
            json!({"strategy": "s2", "alias": "acct_s1",
                   "scope": [{"venue": "hyperliquid", "ticker": "GOLD"}]}),
        ];
        assert!(owned_of_records(&records, "hyperliquid", "acct_s1").is_empty());
    }

    #[test]
    fn a_dex_coin_is_named_by_its_ticker() {
        assert_eq!(ticker_of("xyz:GOLD"), "GOLD");
        assert_eq!(ticker_of("BTC"), "BTC");
    }
}
