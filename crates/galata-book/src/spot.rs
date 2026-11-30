//! **A Hyperliquid spot pair, named by its token** (`holding-factors`; moved
//! from galata-markets' strategies by `consolidate-valuation`).
//!
//! A fill names a pair, `@107` or `PURR/USDC`, while a balance names a token.
//! A spot holding's instrument is its token and `/USDC`, so a token held in
//! spot is never the same instrument as its perpetual (`HYPE/USDC` beside
//! `HYPE`). A `BASE/QUOTE` pair is its base; an `@N` pair is the token a buy
//! of it paid its fee in, which Hyperliquid charges in the token bought. A
//! pair no buy resolves keeps its own name and is returned unresolved.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Map, Value, json};

use crate::assets::{Assets, Kind};

/// A row as galata-markets serves an account's history: the projection's
/// columns.
pub type Row = Map<String, Value>;

/// **A spot holding's instrument**: its token and `/USDC`.
pub fn spot_instrument(token: &str) -> String {
    format!("{token}/USDC")
}

/// The token a spot instrument holds: its pair's base.
pub fn spot_asset(instrument: &str) -> &str {
    instrument.split('/').next().unwrap_or(instrument)
}

fn text<'a>(row: &'a Row, field: &str) -> Option<&'a str> {
    row.get(field)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

/// A row's instrument: its ticker, else its market.
pub fn ticker_of(row: &Row) -> String {
    text(row, "ticker")
        .or_else(|| text(row, "market"))
        .unwrap_or_default()
        .to_string()
}

/// Whether a fill is a spot trade: Hyperliquid's directions `Buy` and `Sell`.
pub fn is_spot(row: &Row) -> bool {
    matches!(text(row, "direction"), Some("Buy" | "Sell"))
}

/// **Every spot fill of a resolvable pair renamed to its token's instrument**
/// (its pair kept as `market`); the `@N` pairs no buy resolves are returned,
/// their fills kept under the pair. A fee paid in a stablecoin names no token.
pub fn resolve_pairs(fills: &mut [Row], assets: &Assets) -> BTreeSet<String> {
    let mut tokens: BTreeMap<String, String> = BTreeMap::new();
    for row in fills.iter().filter(|r| is_spot(r)) {
        let pair = ticker_of(row);
        if let Some((base, _)) = pair.split_once('/') {
            tokens.insert(pair.clone(), spot_instrument(base));
        } else if pair.starts_with('@')
            && text(row, "side") == Some("bid")
            && let Some(token) = text(row, "fee_token")
            && matches!(assets.kind(token), Kind::Factor(_))
        {
            tokens.insert(pair.clone(), spot_instrument(token));
        }
    }
    let mut unresolved = BTreeSet::new();
    for row in fills.iter_mut().filter(|r| is_spot(r)) {
        let pair = ticker_of(row);
        match tokens.get(&pair) {
            Some(token) => {
                row.insert("market".into(), json!(pair));
                row.insert("ticker".into(), json!(token));
            }
            None if pair.starts_with('@') => {
                unresolved.insert(pair);
            }
            None => {}
        }
    }
    unresolved
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(v: Value) -> Row {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn an_index_pair_is_the_token_its_buys_paid_fees_in() {
        let mut fills = vec![
            row(json!({"ticker": "@107", "side": "bid", "fee_token": "HYPE", "direction": "Buy"})),
            row(json!({"ticker": "@107", "side": "ask", "fee_token": "USDC", "direction": "Sell"})),
            row(json!({"ticker": "@200", "side": "ask", "fee_token": "USDC", "direction": "Sell"})),
            row(json!({"ticker": "PURR/USDC", "side": "bid", "direction": "Buy"})),
            row(json!({"ticker": "HYPE", "side": "bid", "direction": "Open Long"})),
        ];
        let unresolved = resolve_pairs(&mut fills, &Assets::default());
        assert_eq!(unresolved, BTreeSet::from(["@200".to_string()]));
        assert_eq!(ticker_of(&fills[0]), "HYPE/USDC");
        assert_eq!(ticker_of(&fills[1]), "HYPE/USDC");
        assert_eq!(fills[1]["market"], "@107");
        assert_eq!(ticker_of(&fills[3]), "PURR/USDC");
        // A perpetual is untouched, and never the spot instrument.
        assert_eq!(ticker_of(&fills[4]), "HYPE");
        assert_eq!(spot_asset("HYPE/USDC"), "HYPE");
    }

    #[test]
    fn a_fee_in_a_stablecoin_names_no_token() {
        let mut fills = vec![row(
            json!({"ticker": "@9", "side": "bid", "fee_token": "USDT0", "direction": "Buy"}),
        )];
        let unresolved = resolve_pairs(&mut fills, &Assets::default());
        assert!(unresolved.contains("@9"));
    }
}
