//! **The declared horizons**: `py/signals/signals.toml`'s `[varcov.<name>]`
//! tables, the one file both calculators read. The EWMA horizons
//! (`corr = "ewma"`) since `add-galata-quant`; the fitted ones (`ccc`, `dcc`)
//! since `port-fitted-covariance-to-rust`, and only once the horizon names in
//! `verdict` the recorded re-run its declaration rests on. A fitted horizon
//! without one is named as skipped, never computed and never written absent
//! on its behalf.

use std::collections::BTreeMap;

/// One EWMA horizon.
#[derive(Debug, Clone, PartialEq)]
pub struct Horizon {
    /// `30m`, `1d`, `1w`.
    pub name: String,
    /// The captured bars it is built from: `1m`, `1d`.
    pub bars: String,
    /// The decay.
    pub lam: f64,
    /// The instruments it covers; `None` covers every instrument the tape
    /// holds bars for (add-galata-quant, measured 2026-11-29: a thin market
    /// in the 30m universe leaves no joint sample at all).
    pub instruments: Option<Vec<String>>,
}

/// One fitted horizon: a GARCH-family margin per instrument and a
/// correlation step, refitted at every run.
#[derive(Debug, Clone, PartialEq)]
pub struct Fitted {
    /// `5m`, `1h`, `4h`.
    pub name: String,
    /// The captured bars it is built from.
    pub bars: String,
    /// `garch` or `gjr`.
    pub model: String,
    /// `t` or `normal`.
    pub dist: String,
    /// `ccc` or `dcc`.
    pub corr: String,
    /// Whether returns are divided by an hour-of-day factor first.
    pub deseasonalise: bool,
    /// The fewest joint returns a fit is made from.
    pub min_obs: usize,
    /// The instruments it covers, as an EWMA horizon's.
    pub instruments: Option<Vec<String>>,
    /// The recorded re-run the declaration rests on (`fitted-model-reruns`).
    pub verdict: String,
}

impl Fitted {
    /// The model's label in a row: `garch-t/ccc`.
    pub fn label(&self) -> String {
        format!("{}-{}/{}", self.model, self.dist, self.corr)
    }
}

/// What `signals.toml` declares for `varcov`.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Declared {
    /// The EWMA horizons.
    pub ewma: Vec<Horizon>,
    /// The fitted horizons that name their verdict.
    pub fitted: Vec<Fitted>,
    /// The fitted horizons that do not yet, by name: skipped.
    pub skipped: Vec<String>,
}

/// The widths a horizon may have, in microseconds, as `py/signals/bars.py`'s.
pub const WIDTH: [(&str, i64); 7] = [
    ("1m", 60_000_000),
    ("5m", 300_000_000),
    ("30m", 1_800_000_000),
    ("1h", 3_600_000_000),
    ("4h", 14_400_000_000),
    ("1d", 86_400_000_000),
    ("1w", 604_800_000_000),
];

/// The intervals the tape captures.
pub const CAPTURED: [&str; 4] = ["1m", "1h", "4h", "1d"];

/// A width's microseconds.
pub fn width(name: &str) -> Option<i64> {
    WIDTH.iter().find(|(n, _)| *n == name).map(|(_, w)| *w)
}

/// Read `signals.toml`'s varcov horizons.
pub fn read(text: &str) -> Result<Declared, String> {
    let doc: toml::Table =
        toml::from_str(text).map_err(|e| format!("signals.toml does not parse: {e}"))?;
    let Some(varcov) = doc.get("varcov").and_then(|v| v.as_table()) else {
        return Ok(Declared::default());
    };
    let known = [
        "bars",
        "corr",
        "model",
        "dist",
        "lam",
        "deseasonalise",
        "min_obs",
        "instruments",
        "verdict",
    ];
    let mut out = Declared::default();
    let tables: BTreeMap<&String, &toml::Value> = varcov.iter().collect();
    for (name, table) in tables {
        let table = table
            .as_table()
            .ok_or_else(|| format!("varcov.{name} is not a table"))?;
        if let Some(k) = table.keys().find(|k| !known.contains(&k.as_str())) {
            return Err(format!("varcov.{name}: unknown key {k}"));
        }
        let corr = table.get("corr").and_then(|v| v.as_str()).unwrap_or("");
        if !matches!(corr, "dcc" | "cdcc" | "ccc" | "ewma") {
            return Err(format!(
                "varcov.{name}: corr must be dcc, cdcc, ccc or ewma"
            ));
        }
        let bars = table
            .get("bars")
            .and_then(|v| v.as_str())
            .ok_or_else(|| format!("varcov.{name}: no bars"))?;
        if !CAPTURED.contains(&bars) {
            return Err(format!(
                "varcov.{name}: bars={bars} is not one the tape captures ({})",
                CAPTURED.join(", ")
            ));
        }
        let (Some(coarse), Some(fine)) = (width(name), width(bars)) else {
            return Err(format!("varcov.{name}: {name} is not a width"));
        };
        if coarse < fine || coarse % fine != 0 {
            return Err(format!(
                "varcov.{name}: {name} is not a whole multiple of {bars}"
            ));
        }
        let lam = match table.get("lam") {
            None => 0.94,
            Some(v) => v
                .as_float()
                .or_else(|| v.as_integer().map(|i| i as f64))
                .ok_or_else(|| format!("varcov.{name}: lam is not a number"))?,
        };
        let instruments = match table.get("instruments") {
            None => None,
            Some(v) => {
                let list = v
                    .as_array()
                    .ok_or_else(|| format!("varcov.{name}: instruments is not a list"))?;
                let mut names = Vec::new();
                for x in list {
                    let t = x.as_str().filter(|t| !t.is_empty()).ok_or_else(|| {
                        format!("varcov.{name}: instruments: {x} is not a ticker")
                    })?;
                    if names.iter().any(|n| n == t) {
                        return Err(format!("varcov.{name}: instruments names {t} twice"));
                    }
                    names.push(t.to_string());
                }
                if names.len() < 2 {
                    return Err(format!(
                        "varcov.{name}: instruments must name at least two, for a covariance"
                    ));
                }
                names.sort();
                Some(names)
            }
        };
        if corr != "ewma" {
            let Some(verdict) = table.get("verdict") else {
                out.skipped.push(name.clone());
                continue;
            };
            let verdict = verdict
                .as_str()
                .filter(|v| !v.is_empty())
                .ok_or_else(|| format!("varcov.{name}: verdict is not a path"))?;
            let text = |key: &str, default: &str| -> Result<String, String> {
                match table.get(key) {
                    None => Ok(default.to_string()),
                    Some(v) => v
                        .as_str()
                        .map(str::to_string)
                        .ok_or_else(|| format!("varcov.{name}: {key} is not a word")),
                }
            };
            let (model, dist) = (text("model", "garch")?, text("dist", "t")?);
            if !matches!(model.as_str(), "garch" | "gjr") {
                return Err(format!(
                    "varcov.{name}: model={model} is not one galata-quant fits (garch, gjr)"
                ));
            }
            if !matches!(dist.as_str(), "t" | "normal") {
                return Err(format!(
                    "varcov.{name}: dist={dist} is not one galata-quant fits (t, normal)"
                ));
            }
            if !matches!(corr, "ccc" | "dcc") {
                return Err(format!(
                    "varcov.{name}: corr={corr} is not one galata-quant fits (ccc, dcc)"
                ));
            }
            let deseasonalise = match table.get("deseasonalise") {
                None => false,
                Some(v) => v
                    .as_bool()
                    .ok_or_else(|| format!("varcov.{name}: deseasonalise is not true or false"))?,
            };
            let min_obs = match table.get("min_obs") {
                None => 500,
                Some(v) => v
                    .as_integer()
                    .filter(|n| *n > 0)
                    .ok_or_else(|| format!("varcov.{name}: min_obs is not a positive count"))?
                    as usize,
            };
            out.fitted.push(Fitted {
                name: name.clone(),
                bars: bars.to_string(),
                model,
                dist,
                corr: corr.to_string(),
                deseasonalise,
                min_obs,
                instruments,
                verdict: verdict.to_string(),
            });
            continue;
        }
        out.ewma.push(Horizon {
            name: name.clone(),
            bars: bars.to_string(),
            lam,
            instruments,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_horizon_may_declare_its_instruments() {
        let d = read(
            "[varcov.30m]\nbars = \"1m\"\ncorr = \"ewma\"\ninstruments = [\"ETH\", \"BTC\"]\n[varcov.1d]\nbars = \"1d\"\ncorr = \"ewma\"\n",
        )
        .unwrap();
        let by = |n: &str| {
            d.ewma
                .iter()
                .find(|h| h.name == n)
                .unwrap()
                .instruments
                .clone()
        };
        assert_eq!(by("30m"), Some(vec!["BTC".into(), "ETH".into()]));
        assert_eq!(by("1d"), None, "absent: every instrument on the tape");
        for bad in [
            "instruments = \"BTC\"",
            "instruments = [\"BTC\"]",
            "instruments = [\"BTC\", \"BTC\"]",
            "instruments = [\"BTC\", 1]",
        ] {
            let text = format!("[varcov.30m]\nbars = \"1m\"\ncorr = \"ewma\"\n{bad}\n");
            assert!(read(&text).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_committed_declaration_reads() {
        let d = read(include_str!("../../../py/signals/signals.toml")).unwrap();
        let h30 = d.ewma.iter().find(|h| h.name == "30m").unwrap();
        assert!(
            h30.instruments
                .as_ref()
                .is_some_and(|i| i.contains(&"BTC".to_string()))
        );
    }

    #[test]
    fn the_ewma_horizons_are_taken_and_the_fitted_named() {
        let d = read(
            r#"
[varcov.5m]
bars = "1m"
model = "garch"
dist = "t"
corr = "ccc"
[varcov.30m]
bars = "1m"
corr = "ewma"
lam = 0.94
[varcov.1w]
bars = "1d"
corr = "ewma"
"#,
        )
        .unwrap();
        assert_eq!(
            d.ewma.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(),
            vec!["1w", "30m"]
        );
        assert_eq!(d.ewma[0].lam, 0.94);
        assert_eq!(d.skipped, vec!["5m"]);
    }

    #[test]
    fn a_fitted_horizon_is_computed_only_with_its_verdict() {
        let d = read(
            r#"
[varcov.4h]
bars = "4h"
model = "gjr"
dist = "t"
corr = "ccc"
instruments = ["BTC", "ETH"]
verdict = "planning/preregistered/fitted-rerun-in-rust.md"
[varcov.1h]
bars = "1h"
corr = "ccc"
deseasonalise = true
"#,
        )
        .unwrap();
        assert_eq!(d.skipped, vec!["1h"], "no verdict: skipped");
        let h4 = &d.fitted[0];
        assert_eq!(
            (h4.name.as_str(), h4.label().as_str(), h4.min_obs),
            ("4h", "gjr-t/ccc", 500)
        );
        assert!(!h4.deseasonalise);
        for bad in [
            "model = \"egarch\"",
            "dist = \"skewt\"",
            "verdict = \"\"",
            "min_obs = 0",
        ] {
            let text =
                format!("[varcov.4h]\nbars = \"4h\"\ncorr = \"ccc\"\nverdict = \"v.md\"\n{bad}\n");
            let text = text.replacen("verdict = \"v.md\"\nverdict", "verdict", 1);
            assert!(read(&text).is_err(), "{bad}");
        }
        let cdcc = "[varcov.4h]\nbars = \"4h\"\ncorr = \"cdcc\"\nverdict = \"v.md\"\n";
        assert!(
            read(cdcc)
                .unwrap_err()
                .contains("not one galata-quant fits")
        );
    }

    #[test]
    fn the_repositorys_signals_toml_reads() {
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../py/signals/signals.toml"
        ))
        .unwrap();
        let d = read(&text).unwrap();
        let names: Vec<&str> = d.ewma.iter().map(|h| h.name.as_str()).collect();
        assert_eq!(names, vec!["1d", "1w", "30m"]);
        assert!(
            d.skipped.is_empty(),
            "every fitted horizon names its verdict"
        );
        let fitted: Vec<&str> = d.fitted.iter().map(|h| h.name.as_str()).collect();
        assert_eq!(fitted, vec!["1h", "4h", "5m"]);
    }

    /// `fitted-model-reruns`, "Leverage is not supported at 4h": the re-run
    /// found no leverage effect in either 4h cell, so 4h declares GARCH, and
    /// every fitted horizon cites the addendum and covers the seven.
    #[test]
    fn the_declaration_follows_the_recorded_verdict() {
        let d = read(include_str!("../../../py/signals/signals.toml")).unwrap();
        let seven: Vec<String> = ["BTC", "CL", "ETH", "GOLD", "HYPE", "NVDA", "XYZ100"]
            .iter()
            .map(|t| t.to_string())
            .collect();
        for h in &d.fitted {
            assert_eq!(h.verdict, "planning/preregistered/fitted-rerun-in-rust.md");
            assert_eq!(
                (h.model.as_str(), h.dist.as_str(), h.corr.as_str()),
                ("garch", "t", "ccc"),
                "{}",
                h.name
            );
            assert_eq!(h.instruments.as_ref(), Some(&seven), "{}", h.name);
            assert_eq!(h.deseasonalise, h.name != "4h", "{}", h.name);
        }
    }
}

/// `[carry]`: each dex's interest-only baseline (hourly), and which
/// instruments are on which dex. `carry`, `basis`, `cascade` and `moments`
/// read it, as `py/signals/carry.py`'s `Declared` does.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Carry {
    /// Each dex's hourly baseline rate.
    pub baselines: BTreeMap<String, f64>,
    /// The dex of each instrument not on the main one.
    pub dex_of: BTreeMap<String, String>,
}

impl Carry {
    /// The dex an instrument is on: `main` unless declared.
    pub fn dex(&self, ticker: &str) -> &str {
        self.dex_of.get(ticker).map_or("main", String::as_str)
    }
}

fn number(value: &toml::Value) -> Option<f64> {
    value
        .as_float()
        .or_else(|| value.as_integer().map(|i| i as f64))
}

/// A positive, finite number, as `py/signals/macro.py`'s `_positive` has it.
fn positive(value: Option<&toml::Value>) -> Option<f64> {
    value.and_then(number).filter(|v| v.is_finite() && *v > 0.0)
}

/// Read `signals.toml`'s `[carry]`. Refused with no `main` baseline, and
/// when a dex is named for an instrument and given none.
pub fn carry(text: &str) -> Result<Carry, String> {
    let doc: toml::Table =
        toml::from_str(text).map_err(|e| format!("signals.toml does not parse: {e}"))?;
    let empty = toml::Table::new();
    let table = match doc.get("carry") {
        None => &empty,
        Some(v) => v.as_table().ok_or("carry is not a table")?,
    };
    let mut out = Carry::default();
    if let Some(baselines) = table.get("baseline") {
        for (dex, rate) in baselines
            .as_table()
            .ok_or("carry.baseline is not a table")?
        {
            let rate =
                number(rate).ok_or_else(|| format!("carry.baseline.{dex} is not a number"))?;
            out.baselines.insert(dex.clone(), rate);
        }
    }
    if !out.baselines.contains_key("main") {
        return Err("carry.baseline must declare main".to_string());
    }
    if let Some(dexes) = table.get("dex") {
        for (dex, tickers) in dexes.as_table().ok_or("carry.dex is not a table")? {
            for ticker in tickers
                .as_array()
                .ok_or_else(|| format!("carry.dex.{dex} is not a list"))?
            {
                let ticker = ticker
                    .as_str()
                    .ok_or_else(|| format!("carry.dex.{dex}: {ticker} is not a ticker"))?;
                out.dex_of.insert(ticker.to_string(), dex.clone());
            }
        }
    }
    let unknown: std::collections::BTreeSet<&str> = out
        .dex_of
        .values()
        .filter(|dex| !out.baselines.contains_key(*dex))
        .map(String::as_str)
        .collect();
    if !unknown.is_empty() {
        return Err(format!(
            "carry.dex names {} without a baseline",
            unknown.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    Ok(out)
}

/// How a market's change is taken from its two oracle prices.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Change {
    /// ln(now / then).
    Log,
    /// now − then, for a yield in percent.
    Difference,
}

impl Change {
    /// The word the declaration uses.
    pub fn name(self) -> &'static str {
        match self {
            Change::Log => "log",
            Change::Difference => "difference",
        }
    }
}

/// One perp standing for part of a class.
#[derive(Debug, Clone, PartialEq)]
pub struct Market {
    /// The tape's bare ticker.
    pub ticker: String,
    /// Its dex.
    pub dex: String,
    /// Whether its change counts negated.
    pub invert: bool,
    /// Its share of the class, the class's weights summing to one.
    pub weight: f64,
    /// How its change is taken.
    pub change: Change,
    /// What its change is multiplied by, to put a class's markets in one unit.
    pub scale: f64,
}

/// One asset class.
#[derive(Debug, Clone, PartialEq)]
pub struct Class {
    /// Its name.
    pub name: String,
    /// θ24: the 24-hour change at which the class alone would leave neutral.
    pub threshold: f64,
    /// Its markets, in the declaration's order.
    pub markets: Vec<Market>,
}

/// `[macro.3h]`.
#[derive(Debug, Clone, PartialEq)]
pub struct Macro {
    /// The classes, by name.
    pub classes: Vec<Class>,
    /// The blend's weight on the scaled 24-hour change.
    pub blend_r24: f64,
    /// The blend's weight on the scaled 3-hour change.
    pub blend_r3: f64,
    /// θ3 = this × θ24.
    pub ratio: f64,
    /// How old a price may be, in microseconds.
    pub stale_us: i64,
}

impl Macro {
    /// Every declared market's ticker, once, in order.
    pub fn tickers(&self) -> Vec<String> {
        let all: std::collections::BTreeSet<&str> = self
            .classes
            .iter()
            .flat_map(|c| c.markets.iter().map(|m| m.ticker.as_str()))
            .collect();
        all.into_iter().map(str::to_string).collect()
    }
}

/// Read `signals.toml`'s `[macro.3h]`, with the refusals of
/// `py/signals/macro.py`.
pub fn macro_3h(text: &str) -> Result<Macro, String> {
    let doc: toml::Table =
        toml::from_str(text).map_err(|e| format!("signals.toml does not parse: {e}"))?;
    let table = doc
        .get("macro")
        .and_then(|m| m.get("3h"))
        .and_then(|t| t.as_table())
        .ok_or("declares no [macro.3h]")?;
    let blend = table.get("blend").and_then(|b| b.as_table());
    let weights = blend
        .filter(|b| b.len() == 2)
        .and_then(|b| positive(b.get("r24")).zip(positive(b.get("r3"))));
    let Some((blend_r24, blend_r3)) = weights else {
        return Err("macro.3h.blend must give r24 and r3, both positive".to_string());
    };
    if (blend_r24 + blend_r3 - 1.0).abs() > 1e-9 {
        return Err(
            "macro.3h.blend must sum to one: the state leaves neutral at a score of one"
                .to_string(),
        );
    }
    let ratio = positive(table.get("threshold_3h_ratio"))
        .ok_or("macro.3h.threshold_3h_ratio must be positive")?;
    let stale =
        positive(table.get("stale_minutes")).ok_or("macro.3h.stale_minutes must be positive")?;
    let mut classes = Vec::new();
    if let Some(declared) = table.get("classes").and_then(|c| c.as_table()) {
        for (name, body) in declared {
            classes.push(class(name, body)?);
        }
    }
    if classes.is_empty() {
        return Err("macro.3h declares no class".to_string());
    }
    // In the declaration's order, as `py/signals` names them: the parsed
    // table is sorted, so each class is placed by where its table is opened.
    classes.sort_by_key(|c| {
        text.find(&format!("[macro.3h.classes.{}]", c.name))
            .unwrap_or(usize::MAX)
    });
    Ok(Macro {
        classes,
        blend_r24,
        blend_r3,
        ratio,
        stale_us: (stale * 60_000_000.0) as i64,
    })
}

fn class(name: &str, body: &toml::Value) -> Result<Class, String> {
    let threshold = positive(body.get("threshold"))
        .ok_or_else(|| format!("macro class {name}: threshold must be positive"))?;
    let declared: Vec<&toml::Value> = body
        .get("markets")
        .and_then(|m| m.as_array())
        .map(|m| m.iter().collect())
        .unwrap_or_default();
    if declared.is_empty() {
        return Err(format!("macro class {name}: no market"));
    }
    let tickers: Vec<&str> = declared
        .iter()
        .map(|m| m.get("ticker").and_then(|t| t.as_str()).unwrap_or(""))
        .collect();
    if tickers.iter().any(|t| t.is_empty()) {
        return Err(format!("macro class {name}: every market needs a ticker"));
    }
    let twice: std::collections::BTreeSet<&str> = tickers
        .iter()
        .filter(|t| tickers.iter().filter(|o| o == t).count() > 1)
        .copied()
        .collect();
    if !twice.is_empty() {
        return Err(format!(
            "macro class {name}: {} named twice",
            twice.into_iter().collect::<Vec<_>>().join(", ")
        ));
    }
    let weighted = declared
        .iter()
        .filter(|m| m.get("weight").is_some())
        .count();
    if weighted != 0 && weighted != declared.len() {
        return Err(format!(
            "macro class {name}: a weight for every market or for none"
        ));
    }
    let mut weights = Vec::new();
    for m in &declared {
        match m.get("weight") {
            None => weights.push(1.0),
            Some(w) => weights.push(
                positive(Some(w))
                    .ok_or_else(|| format!("macro class {name}: weights must be positive"))?,
            ),
        }
    }
    let mut markets = Vec::new();
    let total: f64 = if weighted == 0 {
        declared.len() as f64
    } else {
        weights.iter().sum()
    };
    for (m, weight) in declared.iter().zip(&weights) {
        let change = match m.get("change").map(|c| c.as_str()) {
            None | Some(Some("log")) => Change::Log,
            Some(Some("difference")) => Change::Difference,
            Some(_) => {
                return Err(format!(
                    "macro class {name}: a market's change is one of log, difference"
                ));
            }
        };
        let scale = match m.get("scale") {
            None => 1.0,
            Some(s) => positive(Some(s))
                .ok_or_else(|| format!("macro class {name}: scales must be positive"))?,
        };
        markets.push(Market {
            ticker: m["ticker"].as_str().unwrap_or_default().to_string(),
            dex: m
                .get("dex")
                .and_then(|d| d.as_str())
                .unwrap_or("main")
                .to_string(),
            invert: m.get("invert").and_then(|i| i.as_bool()).unwrap_or(false),
            weight: weight / total,
            change,
            scale,
        });
    }
    Ok(Class {
        name: name.to_string(),
        threshold,
        markets,
    })
}

#[cfg(test)]
mod market_tests {
    use super::*;

    const CARRY: &str = "[carry]\nbaseline = { main = 0.0000125, xyz = 0.00000625 }\ndex = { xyz = [\"CL\", \"GOLD\"] }\n";

    #[test]
    fn an_instrument_is_on_main_unless_declared() {
        let found = carry(CARRY).unwrap();
        assert_eq!(found.dex("CL"), "xyz");
        assert_eq!(found.dex("BTC"), "main");
        assert_eq!(found.baselines["xyz"], 0.00000625);
    }

    #[test]
    fn a_dex_without_a_baseline_is_refused_by_name() {
        let text = "[carry]\nbaseline = { main = 0.0000125 }\ndex = { xyz = [\"CL\"], para = [\"10Y\"] }\n";
        assert_eq!(
            carry(text).unwrap_err(),
            "carry.dex names para, xyz without a baseline"
        );
    }

    #[test]
    fn no_main_baseline_is_refused() {
        assert_eq!(carry("").unwrap_err(), "carry.baseline must declare main");
        assert_eq!(
            carry("[carry]\nbaseline = { xyz = 1e-5 }\n").unwrap_err(),
            "carry.baseline must declare main"
        );
    }

    fn with(body: &str) -> Result<Macro, String> {
        macro_3h(&format!(
            "[macro.3h]\nblend = {{ r24 = 0.7, r3 = 0.3 }}\nthreshold_3h_ratio = 0.35\nstale_minutes = 15\n{body}"
        ))
    }

    #[test]
    fn weights_are_shares_of_the_class() {
        let found = with(
            "[macro.3h.classes.usd]\nthreshold = 0.005\nmarkets = [{ ticker = \"EUR\", dex = \"xyz\", invert = true, weight = 3 }, { ticker = \"JPY\", weight = 1 }]\n\
             [macro.3h.classes.crypto]\nthreshold = 0.01\nmarkets = [{ ticker = \"BTC\" }, { ticker = \"ETH\" }]\n",
        )
        .unwrap();
        assert_eq!(found.classes[0].name, "usd", "the declaration's order");
        let usd = found.classes.iter().find(|c| c.name == "usd").unwrap();
        assert_eq!(usd.markets[0].weight, 0.75);
        assert!(usd.markets[0].invert);
        assert_eq!(usd.markets[1].dex, "main");
        let crypto = found.classes.iter().find(|c| c.name == "crypto").unwrap();
        assert_eq!(crypto.markets[1].weight, 0.5);
        assert_eq!(found.stale_us, 15 * 60_000_000);
        assert_eq!(found.tickers(), ["BTC", "ETH", "EUR", "JPY"]);
    }

    #[test]
    fn each_refusal_of_the_declaration() {
        let class = |markets: &str| {
            with(&format!(
                "[macro.3h.classes.a]\nthreshold = 0.01\nmarkets = {markets}\n"
            ))
            .unwrap_err()
        };
        assert_eq!(macro_3h("").unwrap_err(), "declares no [macro.3h]");
        assert_eq!(with("").unwrap_err(), "macro.3h declares no class");
        assert_eq!(
            macro_3h("[macro.3h]\nblend = { r24 = 0.7 }\n").unwrap_err(),
            "macro.3h.blend must give r24 and r3, both positive"
        );
        assert!(
            macro_3h("[macro.3h]\nblend = { r24 = 0.7, r3 = 0.2 }\n")
                .unwrap_err()
                .starts_with("macro.3h.blend must sum to one")
        );
        assert_eq!(
            macro_3h("[macro.3h]\nblend = { r24 = 0.7, r3 = 0.3 }\nstale_minutes = 15\n")
                .unwrap_err(),
            "macro.3h.threshold_3h_ratio must be positive"
        );
        assert_eq!(
            macro_3h("[macro.3h]\nblend = { r24 = 0.7, r3 = 0.3 }\nthreshold_3h_ratio = 0.35\nstale_minutes = 0\n")
                .unwrap_err(),
            "macro.3h.stale_minutes must be positive"
        );
        assert_eq!(
            with("[macro.3h.classes.a]\nthreshold = -1\nmarkets = [{ ticker = \"BTC\" }]\n")
                .unwrap_err(),
            "macro class a: threshold must be positive"
        );
        assert_eq!(class("[]"), "macro class a: no market");
        assert_eq!(
            class("[{ dex = \"xyz\" }]"),
            "macro class a: every market needs a ticker"
        );
        assert_eq!(
            class("[{ ticker = \"BTC\" }, { ticker = \"BTC\" }]"),
            "macro class a: BTC named twice"
        );
        assert_eq!(
            class("[{ ticker = \"BTC\", weight = 1 }, { ticker = \"ETH\" }]"),
            "macro class a: a weight for every market or for none"
        );
        assert_eq!(
            class("[{ ticker = \"BTC\", weight = 0 }]"),
            "macro class a: weights must be positive"
        );
        assert_eq!(
            class("[{ ticker = \"BTC\", change = \"ratio\" }]"),
            "macro class a: a market's change is one of log, difference"
        );
        assert_eq!(
            class("[{ ticker = \"BTC\", scale = 0 }]"),
            "macro class a: scales must be positive"
        );
    }

    #[test]
    fn the_declaration_the_lane_reads() {
        let text = std::fs::read_to_string(
            std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../py/signals/signals.toml"),
        )
        .unwrap();
        let found = macro_3h(&text).unwrap();
        assert_eq!(found.classes.len(), 5);
        let bonds = found.classes.iter().find(|c| c.name == "bonds").unwrap();
        assert_eq!(bonds.markets[0].change, Change::Difference);
        assert_eq!(bonds.markets[2].scale, 606.0);
        assert_eq!(carry(&text).unwrap().dex("XYZ100"), "xyz");
    }
}
