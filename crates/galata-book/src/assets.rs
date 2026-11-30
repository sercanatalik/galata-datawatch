//! **How assets are named** (`extend-book-risk` D3; moved from galata-risk by
//! `consolidate-valuation`, so galata-markets reads the same table).
//!
//! A spot balance or collateral asset is a holding of the factor its name
//! gives, through the committed `[risk_assets]` table: a stablecoin carries
//! no factor, and an alias values a venue-wrapped token (`UBTC`) as its
//! underlying (`BTC`). The table is parsed strictly here, its one reader.

use std::collections::{BTreeMap, BTreeSet};

/// Stablecoins whether or not the configuration names them.
pub const BUILT_IN_STABLECOINS: [&str; 2] = ["USDC", "USDT0"];

/// What an asset is, for the book.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Kind {
    /// No price risk.
    Stablecoin,
    /// A holding of this factor.
    Factor(String),
}

/// The asset names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Assets {
    stablecoins: BTreeSet<String>,
    aliases: BTreeMap<String, String>,
}

impl Default for Assets {
    fn default() -> Assets {
        Assets {
            stablecoins: BUILT_IN_STABLECOINS.iter().map(|s| s.to_string()).collect(),
            aliases: BTreeMap::new(),
        }
    }
}

fn a_name(s: &str) -> bool {
    !s.is_empty() && s.chars().all(|c| c.is_ascii_alphanumeric())
}

impl Assets {
    /// `[risk_assets]` as galata-datawatch's configuration holds it, parsed
    /// strictly: an unknown key or a name that is not alphanumeric refuses
    /// the start.
    pub fn parse(table: Option<&toml::Table>) -> Result<Assets, String> {
        let mut out = Assets::default();
        let Some(table) = table else { return Ok(out) };
        for (key, value) in table {
            match key.as_str() {
                "stablecoins" => {
                    let list = value
                        .as_array()
                        .ok_or("[risk_assets] stablecoins is not a list")?;
                    for v in list {
                        let name = v.as_str().filter(|s| a_name(s)).ok_or_else(|| {
                            format!("[risk_assets] stablecoins: {v} is not an asset name")
                        })?;
                        out.stablecoins.insert(name.to_string());
                    }
                }
                "aliases" => {
                    let map = value
                        .as_table()
                        .ok_or("[risk_assets] aliases is not a table")?;
                    for (from, to) in map {
                        let to = to
                            .as_str()
                            .filter(|s| a_name(s) && a_name(from))
                            .ok_or_else(|| format!("[risk_assets] aliases: {from} = {to} is not a pair of asset names"))?;
                        out.aliases.insert(from.clone(), to.to_string());
                    }
                }
                other => {
                    return Err(format!(
                        "[risk_assets] has no key {other}: stablecoins and aliases"
                    ));
                }
            }
        }
        if let Some(both) = out.aliases.keys().find(|a| out.stablecoins.contains(*a)) {
            return Err(format!(
                "[risk_assets] names {both} both a stablecoin and an alias"
            ));
        }
        Ok(out)
    }

    /// What an asset is: a stablecoin, or a holding of its (aliased) factor.
    pub fn kind(&self, asset: &str) -> Kind {
        if self.stablecoins.contains(asset) {
            return Kind::Stablecoin;
        }
        Kind::Factor(
            self.aliases
                .get(asset)
                .cloned()
                .unwrap_or_else(|| asset.to_string()),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(text: &str) -> toml::Table {
        toml::from_str(text).unwrap()
    }

    #[test]
    fn the_table_is_parsed_strictly() {
        let a = Assets::parse(Some(&table(
            "stablecoins = [\"USDE\"]\naliases = { UBTC = \"BTC\" }",
        )))
        .unwrap();
        assert_eq!(a.kind("USDE"), Kind::Stablecoin);
        assert_eq!(a.kind("USDC"), Kind::Stablecoin, "built in");
        assert_eq!(a.kind("UBTC"), Kind::Factor("BTC".into()));
        assert_eq!(a.kind("HYPE"), Kind::Factor("HYPE".into()));
        for bad in [
            "stables = []",
            "stablecoins = \"USDC\"",
            "stablecoins = [\"US-DC\"]",
            "aliases = { UBTC = 1 }",
            "stablecoins = [\"UBTC\"]\naliases = { UBTC = \"BTC\" }",
        ] {
            assert!(Assets::parse(Some(&table(bad))).is_err(), "{bad}");
        }
        assert_eq!(Assets::parse(None).unwrap(), Assets::default());
    }

    #[test]
    fn the_committed_table_parses() {
        let text = include_str!("../../../config/datawatch.toml");
        let doc: toml::Table = toml::from_str(text).unwrap();
        let a = Assets::parse(doc.get("risk_assets").and_then(|t| t.as_table())).unwrap();
        assert_eq!(a.kind("UETH"), Kind::Factor("ETH".into()));
        assert_eq!(a.kind("USDT0"), Kind::Stablecoin);
    }
}
