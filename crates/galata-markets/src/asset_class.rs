//! **Each instrument's asset class** (`instrument-reference`,
//! `market-metadata`).
//!
//! A reference row carries the class the venue states for it, recorded by
//! capture with the source `venue`. Where the venue states none, the
//! deployment declares one in `[markets.asset_classes]`, per dex and per
//! instrument, and galata-markets applies it as it serves the row, with the
//! source `declared`:
//!
//! ```toml
//! [markets.asset_classes]
//! dexes = { "hyperliquid/main" = "crypto", "hyperliquid/xyz" = "equity" }
//! instruments = { "hyperliquid/GOLD" = "commodity" }
//! ```
//!
//! A class the venue states wins over a declared one; one declared for an
//! instrument wins over its dex's. An option takes its underlying's class.
//! With none of these the class is absent, never guessed. A class outside
//! the six is refused when the configuration is read, naming the entry.

use std::collections::BTreeMap;

use galata_wire::Instrument;

/// The classes an instrument may be in.
pub use galata_wire::ASSET_CLASSES as CLASSES;

/// The main dex, as a declaration names it.
pub const MAIN_DEX: &str = "main";

/// What the deployment declares.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Declared {
    /// By `(venue, dex)`, the main dex as [`MAIN_DEX`].
    pub dexes: BTreeMap<(String, String), String>,
    /// By `(venue, ticker)`.
    pub instruments: BTreeMap<(String, String), String>,
}

impl Declared {
    /// `[markets.asset_classes]`, as the configuration holds it. None
    /// declared where the table is absent.
    pub fn from_config(markets: Option<&toml::Table>) -> Result<Declared, String> {
        let Some(table) = markets.and_then(|m| m.get("asset_classes")) else {
            return Ok(Declared::default());
        };
        let table = table
            .as_table()
            .ok_or("[markets.asset_classes] is not a table")?;
        let mut declared = Declared::default();
        for (key, value) in table {
            let into = match key.as_str() {
                "dexes" => &mut declared.dexes,
                "instruments" => &mut declared.instruments,
                other => {
                    return Err(format!(
                        "[markets.asset_classes] {other} is not read; it reads dexes and instruments"
                    ));
                }
            };
            let entries = value
                .as_table()
                .ok_or_else(|| format!("[markets.asset_classes] {key} is not a table"))?;
            for (name, class) in entries {
                let entry = format!("[markets.asset_classes] {key} {name:?}");
                let (venue, part) = name
                    .split_once('/')
                    .filter(|(v, p)| !v.is_empty() && !p.is_empty())
                    .ok_or_else(|| {
                        format!(
                            "{entry} is not venue/{}",
                            if key == "dexes" { "dex" } else { "ticker" }
                        )
                    })?;
                let class = class
                    .as_str()
                    .filter(|c| CLASSES.contains(c))
                    .ok_or_else(|| {
                        format!(
                            "{entry}: {class} is not a class; one of {}",
                            CLASSES.join(", ")
                        )
                    })?;
                into.insert((venue.to_string(), part.to_string()), class.to_string());
            }
        }
        Ok(declared)
    }

    /// The class declared for `instrument` on `venue`, and its source.
    fn of(&self, venue: &str, ticker: &str, instrument: &Instrument) -> Option<String> {
        if let Some(class) = self
            .instruments
            .get(&(venue.to_string(), ticker.to_string()))
        {
            return Some(class.clone());
        }
        let dex = instrument
            .dex
            .clone()
            .unwrap_or_else(|| MAIN_DEX.to_string());
        self.dexes.get(&(venue.to_string(), dex)).cloned()
    }
}

/// **Each row's class as it is served**: the venue's where it states one,
/// else the declared, else, for an option, its underlying's, else none.
pub fn apply(rows: &mut [(String, String, Instrument)], declared: &Declared) {
    for (venue, ticker, instrument) in rows.iter_mut() {
        if instrument.asset_class.is_some() {
            continue;
        }
        if let Some(class) = declared.of(venue, ticker, instrument) {
            instrument.asset_class = Some(class);
            instrument.asset_class_source = Some("declared".into());
        }
    }
    // An option takes its underlying's class: any instrument whose ticker is
    // the option's base, on any venue, as just stated.
    let by_ticker: BTreeMap<String, (String, String)> = rows
        .iter()
        .filter(|(_, _, i)| i.strike.is_none())
        .filter_map(|(_, t, i)| {
            Some((
                t.clone(),
                (i.asset_class.clone()?, i.asset_class_source.clone()?),
            ))
        })
        .collect();
    for (_, _, instrument) in rows.iter_mut() {
        if instrument.asset_class.is_none()
            && instrument.strike.is_some()
            && let Some((class, source)) = by_ticker.get(&instrument.base)
        {
            instrument.asset_class = Some(class.clone());
            instrument.asset_class_source = Some(source.clone());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(text: &str) -> toml::Table {
        let doc: toml::Table = toml::from_str(text).unwrap();
        doc["markets"].as_table().unwrap().clone()
    }

    fn row(venue: &str, ticker: &str, dex: Option<&str>) -> (String, String, Instrument) {
        let instrument: Instrument = serde_json::from_value(serde_json::json!({
            "tick_size": "0.1", "lot_size": "0.01", "min_size": "0.01",
            "contract_type": "perp", "base": ticker, "quote": "USDC",
            "hours": "continuous", "active": true, "venue_index": null,
            "ui_multiplier": null, "observed_at": 1, "dex": dex,
        }))
        .unwrap();
        (venue.into(), ticker.into(), instrument)
    }

    #[test]
    fn the_venue_wins_an_instrument_overrides_its_dex_and_an_option_takes_its_underlyings() {
        let declared = Declared::from_config(Some(&table(
            "[markets.asset_classes]\ndexes = { \"hyperliquid/xyz\" = \"equity\", \"hyperliquid/main\" = \"crypto\" }\ninstruments = { \"hyperliquid/GOLD\" = \"commodity\" }\n",
        )))
        .unwrap();
        let mut stated = row("hyperliquid", "CL", Some("xyz"));
        stated.2.asset_class = Some("commodity".into());
        stated.2.asset_class_source = Some("venue".into());
        let mut option = row("derive-xyz", "ETH-20261225-2000-C", None);
        option.2.base = "ETH".into();
        option.2.strike = Some("2000".parse().unwrap());
        let mut rows = vec![
            stated,
            row("hyperliquid", "NVDA", Some("xyz")),
            row("hyperliquid", "GOLD", Some("xyz")),
            row("hyperliquid", "ETH", None),
            option,
            row("other-venue", "X", None),
        ];
        apply(&mut rows, &declared);
        let class = |t: &str| {
            let i = &rows.iter().find(|(_, x, _)| x == t).unwrap().2;
            (i.asset_class.clone(), i.asset_class_source.clone())
        };
        let some = |c: &str, s: &str| (Some(c.to_string()), Some(s.to_string()));
        assert_eq!(class("CL"), some("commodity", "venue"), "the venue's wins");
        assert_eq!(class("NVDA"), some("equity", "declared"));
        assert_eq!(
            class("GOLD"),
            some("commodity", "declared"),
            "its own over its dex's"
        );
        assert_eq!(class("ETH"), some("crypto", "declared"));
        assert_eq!(
            class("ETH-20261225-2000-C"),
            some("crypto", "declared"),
            "its underlying's"
        );
        assert_eq!(class("X"), (None, None), "neither: none");
    }

    #[test]
    fn a_dex_and_an_instrument_overriding_it_are_read_and_a_bad_class_refused() {
        let d = Declared::from_config(Some(&table(
            "[markets.asset_classes]\ndexes = { \"hyperliquid/xyz\" = \"equity\" }\ninstruments = { \"hyperliquid/GOLD\" = \"commodity\" }\n",
        )))
        .unwrap();
        assert_eq!(d.dexes[&("hyperliquid".into(), "xyz".into())], "equity");
        assert_eq!(
            d.instruments[&("hyperliquid".into(), "GOLD".into())],
            "commodity"
        );
        let bad = Declared::from_config(Some(&table(
            "[markets.asset_classes]\ndexes = { \"hyperliquid/xyz\" = \"metals\" }\n",
        )))
        .unwrap_err();
        assert!(
            bad.contains("\"hyperliquid/xyz\"") && bad.contains("metals"),
            "{bad}"
        );
        assert_eq!(Declared::from_config(None).unwrap(), Declared::default());
    }
}
