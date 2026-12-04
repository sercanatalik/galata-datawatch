//! **An algo's params** (`add-algo-params`): what an algo declares it can be
//! tuned by, and the values an algo's record holds for them.
//!
//! The algo declares each param once, with its kind, default, allowed range or
//! list, how it is set (for the algo, per asset class, per instrument), when a
//! change reaches it (live, or at its next start) and which direction adds
//! risk. The runner reports the declaration; galata-markets checks each
//! change against it; a reader draws a form from it and knows no param by name.
//!
//! ```text
//!   kind       a value is            e.g.
//!   usd        a decimal string      "228"     US dollars
//!   decimal    a decimal string      "0.219"
//!   percent    a decimal string      "0.5"     percentage points: 0.5 is 0.5%
//!   int        a JSON integer        5
//!   bool       a JSON boolean        true
//!   choice     a JSON string         "entry"   one of the declared list
//! ```
//!
//! Decimals are strings, as every amount of money is on the bus. A record's
//! value for a param set per class or per instrument is an object keyed by the
//! class or the instrument (`<venue>:<ticker>`).

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::Num;

/// What kind of value a param takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParamKind {
    /// An amount in US dollars.
    Usd,
    /// A decimal.
    Decimal,
    /// Percentage points.
    Percent,
    /// A whole number.
    Int,
    /// Yes or no.
    Bool,
    /// One of a declared list.
    Choice,
}

/// How a param's value is set.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Per {
    /// One value for the algo.
    #[default]
    Algo,
    /// A value per asset class, as the algo's scope names its classes.
    Class,
    /// A value per instrument of its scope.
    Instrument,
}

/// When a change reaches the algo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Applies {
    /// In its next callback.
    #[default]
    Live,
    /// From its next start, an enable.
    AtStart,
}

/// Which direction of a change adds risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Riskier {
    /// A higher value.
    Higher,
    /// A lower value.
    Lower,
    /// Neither direction is known to be safer: every change counts as riskier.
    #[default]
    Neither,
}

/// **One declared param.**
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParamSpec {
    /// Its name, a galata token.
    pub name: String,
    /// Its kind.
    pub kind: ParamKind,
    /// The value used where none is set.
    pub default: Value,
    /// The least value allowed, for a numeric kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<Num>,
    /// The greatest value allowed, for a numeric kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<Num>,
    /// The values allowed, for a choice.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub choices: Vec<String>,
    /// Its unit, as a reader shows it: `$`, `%`, `h`; empty where none.
    #[serde(default)]
    pub unit: String,
    /// The group a reader shows it in.
    #[serde(default)]
    pub group: String,
    /// One line on what it does.
    #[serde(default)]
    pub help: String,
    /// How it is set.
    #[serde(default)]
    pub per: Per,
    /// When a change reaches the algo.
    #[serde(default)]
    pub applies: Applies,
    /// Which direction adds risk.
    #[serde(default)]
    pub riskier: Riskier,
}

/// **A param's value, read by its kind.**
#[derive(Debug, Clone, PartialEq)]
pub enum Typed {
    /// A USD amount, decimal or percent.
    Num(Num),
    /// A whole number.
    Int(i64),
    /// Yes or no.
    Bool(bool),
    /// One of the list.
    Choice(String),
}

impl Typed {
    /// As a decimal, for a numeric kind.
    pub fn num(&self) -> Option<Num> {
        match self {
            Typed::Num(n) => Some(*n),
            Typed::Int(i) => Some(Num::from(*i)),
            _ => None,
        }
    }
}

/// How a change compares on risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Risk {
    /// The value is unchanged.
    Same,
    /// It moved in the safer direction.
    Less,
    /// It moved in the riskier direction, or in a param of neither.
    More,
}

impl ParamSpec {
    fn new(name: &str, kind: ParamKind, default: Value) -> ParamSpec {
        ParamSpec {
            name: name.into(),
            kind,
            default,
            min: None,
            max: None,
            choices: Vec::new(),
            unit: String::new(),
            group: String::new(),
            help: String::new(),
            per: Per::Algo,
            applies: Applies::Live,
            riskier: Riskier::Neither,
        }
    }

    /// An amount in US dollars, its default as a decimal string.
    pub fn usd(name: &str, default: &str) -> ParamSpec {
        let mut spec = ParamSpec::new(name, ParamKind::Usd, Value::String(default.into()));
        spec.unit = "$".into();
        spec
    }

    /// A decimal, its default as a decimal string.
    pub fn decimal(name: &str, default: &str) -> ParamSpec {
        ParamSpec::new(name, ParamKind::Decimal, Value::String(default.into()))
    }

    /// Percentage points, its default as a decimal string: `"0.5"` is 0.5%.
    pub fn percent(name: &str, default: &str) -> ParamSpec {
        let mut spec = ParamSpec::new(name, ParamKind::Percent, Value::String(default.into()));
        spec.unit = "%".into();
        spec
    }

    /// A whole number.
    pub fn int(name: &str, default: i64) -> ParamSpec {
        ParamSpec::new(name, ParamKind::Int, Value::from(default))
    }

    /// Yes or no.
    pub fn bool(name: &str, default: bool) -> ParamSpec {
        ParamSpec::new(name, ParamKind::Bool, Value::Bool(default))
    }

    /// One of `choices`.
    pub fn choice<'a>(
        name: &str,
        default: &str,
        choices: impl IntoIterator<Item = &'a str>,
    ) -> ParamSpec {
        let mut spec = ParamSpec::new(name, ParamKind::Choice, Value::String(default.into()));
        spec.choices = choices.into_iter().map(str::to_string).collect();
        spec
    }

    /// Allowed from `min` to `max`, each a decimal string.
    ///
    /// # Panics
    ///
    /// On a bound that is not a decimal: a declaration is written in code.
    pub fn range(mut self, min: &str, max: &str) -> ParamSpec {
        self.min = Some(min.parse().expect("a decimal bound"));
        self.max = Some(max.parse().expect("a decimal bound"));
        self
    }

    /// Shown with this unit.
    pub fn unit(mut self, unit: &str) -> ParamSpec {
        self.unit = unit.into();
        self
    }

    /// Shown in this group.
    pub fn group(mut self, group: &str) -> ParamSpec {
        self.group = group.into();
        self
    }

    /// With this help line.
    pub fn help(mut self, help: &str) -> ParamSpec {
        self.help = help.into();
        self
    }

    /// Set this way.
    pub fn per(mut self, per: Per) -> ParamSpec {
        self.per = per;
        self
    }

    /// Taken at the algo's next start, not live.
    pub fn at_start(mut self) -> ParamSpec {
        self.applies = Applies::AtStart;
        self
    }

    /// Riskier in this direction.
    pub fn riskier(mut self, riskier: Riskier) -> ParamSpec {
        self.riskier = riskier;
        self
    }

    /// **Read a value by this param's kind**, or why it does not fit: the
    /// wrong kind, outside the range, not in the list.
    pub fn read(&self, value: &Value) -> Result<Typed, String> {
        let typed = match self.kind {
            ParamKind::Usd | ParamKind::Decimal | ParamKind::Percent => {
                let text = value
                    .as_str()
                    .ok_or_else(|| format!("{} takes a decimal, as a string", self.name))?;
                let num: Num = text
                    .parse()
                    .map_err(|_| format!("{} takes a decimal; {text} is not one", self.name))?;
                Typed::Num(num)
            }
            ParamKind::Int => Typed::Int(
                value
                    .as_i64()
                    .ok_or_else(|| format!("{} takes a whole number", self.name))?,
            ),
            ParamKind::Bool => Typed::Bool(
                value
                    .as_bool()
                    .ok_or_else(|| format!("{} takes true or false", self.name))?,
            ),
            ParamKind::Choice => {
                let text = value
                    .as_str()
                    .ok_or_else(|| format!("{} takes one of {:?}", self.name, self.choices))?;
                if !self.choices.iter().any(|c| c == text) {
                    return Err(format!(
                        "{} takes one of {:?}; {text} is not one",
                        self.name, self.choices
                    ));
                }
                Typed::Choice(text.into())
            }
        };
        if let Some(n) = typed.num() {
            let below = self.min.is_some_and(|min| n < min);
            let above = self.max.is_some_and(|max| n > max);
            if below || above {
                return Err(format!(
                    "{} is allowed from {} to {}; {n} is outside it",
                    self.name,
                    self.min.map_or("any".into(), |m| m.to_string()),
                    self.max.map_or("any".into(), |m| m.to_string()),
                ));
            }
        }
        Ok(typed)
    }

    /// **How a change from `old` to `new` compares on risk**, each a value
    /// this param reads. A param of neither direction counts every change as
    /// riskier.
    pub fn risk(&self, old: &Typed, new: &Typed) -> Risk {
        if old == new {
            return Risk::Same;
        }
        match (self.riskier, old.num(), new.num()) {
            (Riskier::Higher, Some(o), Some(n)) if n < o => Risk::Less,
            (Riskier::Lower, Some(o), Some(n)) if n > o => Risk::Less,
            _ => Risk::More,
        }
    }
}

/// **Check a declaration against itself**: each name a galata token and
/// given once, a numeric range with its least no greater than its greatest,
/// a choice with a list, and each default a value its param reads.
pub fn check_declaration(params: &[ParamSpec]) -> Result<(), String> {
    let mut seen = std::collections::BTreeSet::new();
    for spec in params {
        let token = !spec.name.is_empty()
            && spec.name.len() <= crate::MAX_TOKEN
            && spec
                .name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_');
        if !token {
            return Err(format!("the param {:?} is not a galata token", spec.name));
        }
        if !seen.insert(spec.name.as_str()) {
            return Err(format!("the param {} is declared twice", spec.name));
        }
        if let (Some(min), Some(max)) = (spec.min, spec.max)
            && min > max
        {
            return Err(format!(
                "the param {} allows from {min} to {max}",
                spec.name
            ));
        }
        if spec.kind == ParamKind::Choice && spec.choices.is_empty() {
            return Err(format!("the param {} is a choice of nothing", spec.name));
        }
        spec.read(&spec.default)
            .map_err(|e| format!("the param {}'s default does not fit: {e}", spec.name))?;
    }
    Ok(())
}

/// **The values an algo's record holds**, by param name: a value for a param
/// set for the algo, or an object of values by class or instrument.
pub type Values = BTreeMap<String, Value>;

/// The key of an instrument in a value set per instrument: `<venue>:<ticker>`.
pub fn instrument_key(venue: &str, ticker: &str) -> String {
    format!("{venue}:{ticker}")
}

/// **The value a param takes for a class and an instrument**: the record's
/// where it holds one that fits, else the default. `class` and `instrument`
/// are what the param is set by; a param set for the algo ignores both.
pub fn resolve(
    spec: &ParamSpec,
    values: &Values,
    class: Option<&str>,
    instrument: Option<&str>,
) -> Typed {
    let stored = values.get(&spec.name).and_then(|v| match spec.per {
        Per::Algo => Some(v),
        Per::Class => class.and_then(|c| v.get(c)),
        Per::Instrument => instrument.and_then(|i| v.get(i)),
    });
    stored
        .and_then(|v| spec.read(v).ok())
        .unwrap_or_else(|| spec.read(&spec.default).expect("a checked default"))
}

/// **A stored value that does not fit the declaration**: its param, the key
/// it is stored under where the param is set per class or instrument, and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Unfit {
    /// The param's name.
    pub name: String,
    /// The class or instrument, where set by one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Why it does not fit.
    pub reason: String,
}

/// **Every stored value the declaration does not allow**: a param it does not
/// declare, a value that is not an object where the param is set by key, or a
/// value its param does not read.
pub fn unfit(params: &[ParamSpec], values: &Values) -> Vec<Unfit> {
    let mut out = Vec::new();
    for (name, value) in values {
        let Some(spec) = params.iter().find(|p| &p.name == name) else {
            out.push(Unfit {
                name: name.clone(),
                key: None,
                reason: "no longer declared".into(),
            });
            continue;
        };
        match (spec.per, value.as_object()) {
            (Per::Algo, _) => {
                if let Err(reason) = spec.read(value) {
                    out.push(Unfit {
                        name: name.clone(),
                        key: None,
                        reason,
                    });
                }
            }
            (_, Some(by_key)) => {
                for (key, v) in by_key {
                    if let Err(reason) = spec.read(v) {
                        out.push(Unfit {
                            name: name.clone(),
                            key: Some(key.clone()),
                            reason,
                        });
                    }
                }
            }
            (_, None) => out.push(Unfit {
                name: name.clone(),
                key: None,
                reason: "is set by key and holds no object".into(),
            }),
        }
    }
    out
}

/// **One value a change moves**: its param, the class or instrument where the
/// param is set by one, and how the move compares on risk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Move {
    /// The param.
    pub name: String,
    /// The class or instrument, where set by one.
    pub key: Option<String>,
    /// How it compares.
    pub risk: Risk,
}

/// **How each value a change moves compares on risk**: for every param and,
/// where the param is set per class or per instrument, for every key of
/// `keys_of` it (the scope's classes or instruments) and every key either
/// side stores, the value in force before against the value after, each the
/// stored value where it fits, else the default. Clearing a value is judged
/// as moving to the default. Values that do not change are left out.
pub fn moves(
    params: &[ParamSpec],
    before: &Values,
    after: &Values,
    classes: &[String],
    instruments: &[String],
) -> Vec<Move> {
    let mut out = Vec::new();
    for spec in params {
        let keys: Vec<Option<String>> = match spec.per {
            Per::Algo => vec![None],
            Per::Class | Per::Instrument => {
                let mut keys: std::collections::BTreeSet<String> = match spec.per {
                    Per::Class => classes.iter().cloned().collect(),
                    _ => instruments.iter().cloned().collect(),
                };
                for side in [before, after] {
                    if let Some(by_key) = side.get(&spec.name).and_then(Value::as_object) {
                        keys.extend(by_key.keys().cloned());
                    }
                }
                keys.into_iter().map(Some).collect()
            }
        };
        for key in keys {
            let (class, instrument) = match spec.per {
                Per::Class => (key.as_deref(), None),
                Per::Instrument => (None, key.as_deref()),
                Per::Algo => (None, None),
            };
            let old = resolve(spec, before, class, instrument);
            let new = resolve(spec, after, class, instrument);
            let risk = spec.risk(&old, &new);
            if risk != Risk::Same {
                out.push(Move {
                    name: spec.name.clone(),
                    key,
                    risk,
                });
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn budget() -> ParamSpec {
        ParamSpec::usd("budget", "228")
            .range("50", "400")
            .per(Per::Class)
            .riskier(Riskier::Higher)
            .group("Sizing")
            .help("the daily volatility budget of one instrument's cap")
    }

    #[test]
    fn a_param_declared_per_asset_class_states_each_property() {
        let wire = serde_json::to_value(budget()).unwrap();
        assert_eq!(
            wire,
            json!({
                "name": "budget", "kind": "usd", "default": "228", "min": "50", "max": "400",
                "unit": "$", "group": "Sizing",
                "help": "the daily volatility budget of one instrument's cap",
                "per": "class", "applies": "live", "riskier": "higher"
            })
        );
        let back: ParamSpec = serde_json::from_value(wire).unwrap();
        assert_eq!(back, budget());
    }

    #[test]
    fn a_declaration_that_contradicts_itself_is_refused_naming_the_param() {
        let outside = ParamSpec::usd("budget", "500").range("50", "400");
        assert!(
            check_declaration(&[outside])
                .unwrap_err()
                .contains("budget")
        );
        let twice = [ParamSpec::int("levels", 5), ParamSpec::int("levels", 4)];
        assert!(check_declaration(&twice).unwrap_err().contains("twice"));
        let spaced = ParamSpec::int("two words", 1);
        assert!(check_declaration(&[spaced]).unwrap_err().contains("token"));
        let empty = ParamSpec::choice("mode", "a", []);
        assert!(check_declaration(&[empty]).is_err());
        let inverted = ParamSpec::decimal("k", "1").range("2", "1");
        assert!(check_declaration(&[inverted]).is_err());
        assert!(check_declaration(&[budget(), ParamSpec::bool("on", true)]).is_ok());
    }

    #[test]
    fn a_value_is_read_by_its_kind_and_range() {
        let spec = ParamSpec::percent("step_min", "0.5").range("0.1", "2");
        assert_eq!(
            spec.read(&json!("0.3")),
            Ok(Typed::Num("0.3".parse().unwrap()))
        );
        let err = spec.read(&json!("0.05")).unwrap_err();
        assert!(err.contains("step_min") && err.contains("0.1"), "{err}");
        assert!(spec.read(&json!(0.3)).is_err(), "a decimal is a string");
        let mode = ParamSpec::choice("mode", "entry", ["entry", "off"]);
        assert!(mode.read(&json!("level")).is_err());
        assert!(ParamSpec::int("n", 1).read(&json!(1.5)).is_err());
    }

    #[test]
    fn risk_follows_the_declared_direction_and_neither_is_always_riskier() {
        let higher = budget();
        let n = |s: &str| Typed::Num(s.parse().unwrap());
        assert_eq!(higher.risk(&n("228"), &n("180")), Risk::Less);
        assert_eq!(higher.risk(&n("180"), &n("228")), Risk::More);
        assert_eq!(higher.risk(&n("180"), &n("180")), Risk::Same);
        let lower = ParamSpec::int("levels", 5).riskier(Riskier::Lower);
        assert_eq!(lower.risk(&Typed::Int(5), &Typed::Int(6)), Risk::Less);
        assert_eq!(lower.risk(&Typed::Int(5), &Typed::Int(4)), Risk::More);
        let neither = ParamSpec::decimal("widen", "0");
        assert_eq!(neither.risk(&n("0"), &n("0.1")), Risk::More);
        assert_eq!(neither.risk(&n("0.2"), &n("0")), Risk::More);
    }

    #[test]
    fn a_value_resolves_per_class_and_falls_back_to_the_default() {
        let spec = budget();
        let values: Values = [("budget".to_string(), json!({"equities": "180"}))].into();
        let n = |s: &str| Typed::Num(s.parse().unwrap());
        assert_eq!(resolve(&spec, &values, Some("equities"), None), n("180"));
        assert_eq!(resolve(&spec, &values, Some("crypto"), None), n("228"));
        assert_eq!(resolve(&spec, &values, None, None), n("228"));
        let outside: Values = [("budget".to_string(), json!({"equities": "900"}))].into();
        assert_eq!(resolve(&spec, &outside, Some("equities"), None), n("228"));
    }

    #[test]
    fn a_changes_moves_are_judged_per_key_with_clearing_as_a_move_to_the_default() {
        let params = [
            budget(),
            ParamSpec::int("stop_levels", 3)
                .range("2", "6")
                .riskier(Riskier::Higher),
            ParamSpec::decimal("widen", "0").range("0", "1").at_start(),
        ];
        let classes = ["crypto".to_string(), "equities".to_string()];
        let before: Values = [
            ("budget".to_string(), json!({"equities": "180"})),
            ("stop_levels".to_string(), json!(3)),
        ]
        .into();
        // Lower one class, change nothing else: one move, less risky.
        let lower: Values = [
            ("budget".to_string(), json!({"equities": "150"})),
            ("stop_levels".to_string(), json!(3)),
        ]
        .into();
        let found = moves(&params, &before, &lower, &classes, &[]);
        assert_eq!(
            found,
            [Move {
                name: "budget".into(),
                key: Some("equities".into()),
                risk: Risk::Less
            }]
        );
        // Clearing equities moves it from 180 back to the default 228: more.
        let cleared: Values = [("stop_levels".to_string(), json!(2))].into();
        let found = moves(&params, &before, &cleared, &classes, &[]);
        assert_eq!(found.len(), 2);
        assert!(found.contains(&Move {
            name: "budget".into(),
            key: Some("equities".into()),
            risk: Risk::More
        }));
        assert!(found.contains(&Move {
            name: "stop_levels".into(),
            key: None,
            risk: Risk::Less
        }));
        // A param of neither direction: any move is riskier.
        let widened: Values = [("widen".to_string(), json!("0.1"))].into();
        let found = moves(&params, &Values::new(), &widened, &classes, &[]);
        assert_eq!(found[0].risk, Risk::More);
        // An equal value is no move.
        assert!(moves(&params, &before, &before, &classes, &[]).is_empty());
    }

    #[test]
    fn stored_values_the_declaration_does_not_allow_are_named() {
        let params = [
            ParamSpec::percent("open_share", "85").range("50", "90"),
            budget(),
        ];
        let values: Values = [
            ("open_share".to_string(), json!("98")),
            ("levels".to_string(), json!(4)),
            (
                "budget".to_string(),
                json!({"crypto": "100", "equities": "10"}),
            ),
        ]
        .into();
        let found = unfit(&params, &values);
        let names: Vec<_> = found
            .iter()
            .map(|u| (u.name.as_str(), u.key.as_deref()))
            .collect();
        assert_eq!(
            names,
            [
                ("budget", Some("equities")),
                ("levels", None),
                ("open_share", None)
            ]
        );
        assert!(found[1].reason.contains("no longer declared"));
    }
}
