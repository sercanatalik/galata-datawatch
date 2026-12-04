//! **The owner's three limits** (`risk-limits`, design D6).
//!
//! Read from the `[risk]` table of this machine's overlay — never the
//! committed file, which is public and would say how large the book is — and
//! parsed strictly here, the one reader of the block: an unknown key, a value
//! that is not a positive number, refuses the start.
//!
//! Each limit's state is `within`, `breached` or `unmeasured`:
//!
//! - **breached** when its figure exceeds the limit;
//! - **within** again only once the figure falls to 95% of the limit or
//!   under: a book hovering at the line does not alert every five minutes;
//! - **unmeasured** when its figure could not be computed, with the reasons.
//!
//! A limit with no value is not evaluated, and says so.

use crate::book::Unmeasured;

/// The recovery band: a breached limit is within again at this fraction of it.
pub const RECOVERY: f64 = 0.95;

/// The three limits, each optional.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Limits {
    /// 1-day VaR at 99%, USD.
    pub max_var_99_usd: Option<f64>,
    /// Gross exposure, USD.
    pub max_gross_usd: Option<f64>,
    /// The largest factor's share of VaR, percent.
    pub max_factor_share_pct: Option<f64>,
}

/// The limits' names, as published.
pub const NAMES: [&str; 3] = ["var_99", "gross", "factor_share"];

impl Limits {
    /// `[risk]` as galata-datawatch's configuration holds it, parsed strictly.
    pub fn parse(table: Option<&toml::Table>) -> Result<Limits, String> {
        let mut out = Limits::default();
        let Some(table) = table else { return Ok(out) };
        for (key, value) in table {
            // The ladders' shocks, a list: read and bounded by [`spot_shocks`].
            if key == "spot_shocks" {
                continue;
            }
            // The sub-books, a list of tables: read by `books::Groups`.
            if key == "books" {
                continue;
            }
            let v = value
                .as_float()
                .or_else(|| value.as_integer().map(|i| i as f64))
                .ok_or_else(|| format!("[risk] {key} is not a number"))?;
            if !(v > 0.0 && v.is_finite()) {
                return Err(format!("[risk] {key} = {v} must be a positive number"));
            }
            match key.as_str() {
                "max_var_99_usd" => out.max_var_99_usd = Some(v),
                "max_gross_usd" => out.max_gross_usd = Some(v),
                "max_factor_share_pct" if v <= 100.0 => out.max_factor_share_pct = Some(v),
                "max_factor_share_pct" => {
                    return Err(format!("[risk] max_factor_share_pct = {v} is over 100"));
                }
                // A stress setting, not a limit: read by [`vega_shock_points`].
                "vega_shock_points" => {}
                other => {
                    return Err(format!(
                        "[risk] has no key {other}: max_var_99_usd, max_gross_usd, max_factor_share_pct, vega_shock_points and spot_shocks"
                    ));
                }
            }
        }
        Ok(out)
    }

    fn of(&self, name: &str) -> Option<f64> {
        match name {
            "var_99" => self.max_var_99_usd,
            "gross" => self.max_gross_usd,
            "factor_share" => self.max_factor_share_pct,
            _ => None,
        }
    }
}

/// The vega shock when `[risk]` sets none, in volatility points.
pub const VEGA_SHOCK_DEFAULT: f64 = 5.0;

/// The volatility shock the options' vega loss is stated at (`extend-book-risk`
/// D5), from `[risk]`, which [`Limits::parse`] has already bounded.
pub fn vega_shock_points(table: Option<&toml::Table>) -> f64 {
    table
        .and_then(|t| t.get("vega_shock_points"))
        .and_then(|v| v.as_float().or_else(|| v.as_integer().map(|i| i as f64)))
        .unwrap_or(VEGA_SHOCK_DEFAULT)
}

/// The ladders' spot shocks when `[risk]` sets none, in percent (`option-risk`).
pub const SPOT_SHOCKS_DEFAULT_PCT: [f64; 11] = [
    -20.0, -10.0, -5.0, -2.0, -1.0, 0.0, 1.0, 2.0, 5.0, 10.0, 20.0,
];

/// The relative spot shocks the ladders are stated at, as fractions, sorted,
/// always including 0: `[risk] spot_shocks`, in percent, or the eleven
/// defaults. A shock at or below −100% (a spot of zero or less) is refused.
pub fn spot_shocks(table: Option<&toml::Table>) -> Result<Vec<f64>, String> {
    let pct: Vec<f64> = match table.and_then(|t| t.get("spot_shocks")) {
        None => SPOT_SHOCKS_DEFAULT_PCT.to_vec(),
        Some(v) => v
            .as_array()
            .ok_or("[risk] spot_shocks must be a list of percentages")?
            .iter()
            .map(|x| {
                x.as_float()
                    .or_else(|| x.as_integer().map(|i| i as f64))
                    .ok_or_else(|| format!("[risk] spot_shocks holds {x}, which is not a number"))
            })
            .collect::<Result<_, _>>()?,
    };
    let mut out = Vec::with_capacity(pct.len() + 1);
    for p in pct {
        if !p.is_finite() {
            return Err(format!("[risk] spot_shocks holds {p}, which is not finite"));
        }
        if p <= -100.0 {
            return Err(format!(
                "[risk] spot_shocks holds {p}%: a spot shock must be above -100%"
            ));
        }
        out.push(p / 100.0);
    }
    if !out.contains(&0.0) {
        out.push(0.0);
    }
    out.sort_by(f64::total_cmp);
    out.dedup();
    Ok(out)
}

/// A limit's state.
#[derive(Debug, Clone, PartialEq)]
pub enum State {
    /// No value is set for it.
    NotSet,
    Within {
        figure: f64,
        limit: f64,
    },
    Breached {
        figure: f64,
        limit: f64,
    },
    Unmeasured {
        limit: f64,
        reasons: Vec<Unmeasured>,
    },
}

impl State {
    /// `not_set`, `within`, `breached`, `unmeasured`.
    pub fn word(&self) -> &'static str {
        match self {
            State::NotSet => "not_set",
            State::Within { .. } => "within",
            State::Breached { .. } => "breached",
            State::Unmeasured { .. } => "unmeasured",
        }
    }
}

/// One limit's state given its figure (or why there is none) and its state
/// before, for the recovery band.
pub fn evaluate(
    limit: Option<f64>,
    figure: &Result<f64, Vec<Unmeasured>>,
    before: Option<&str>,
) -> State {
    let Some(limit) = limit else {
        return State::NotSet;
    };
    match figure {
        Err(reasons) => State::Unmeasured {
            limit,
            reasons: reasons.clone(),
        },
        Ok(f) if *f > limit => State::Breached { figure: *f, limit },
        Ok(f) if before == Some("breached") && *f > RECOVERY * limit => {
            State::Breached { figure: *f, limit }
        }
        Ok(f) => State::Within { figure: *f, limit },
    }
}

/// Every limit's state, in [`NAMES`]' order, from the three figures.
pub fn evaluate_all(
    limits: &Limits,
    figures: [&Result<f64, Vec<Unmeasured>>; 3],
    before: &[(String, String)],
) -> Vec<(String, State)> {
    NAMES
        .iter()
        .zip(figures)
        .map(|(name, figure)| {
            let was = before
                .iter()
                .find(|(n, _)| n == name)
                .map(|(_, w)| w.as_str());
            (name.to_string(), evaluate(limits.of(name), figure, was))
        })
        .collect()
}

/// The changes from `before` to `now`: `(limit, from, to)`. A limit not seen
/// before changes from `not_set` only when it is set now.
pub fn changes(
    before: &[(String, String)],
    now: &[(String, State)],
) -> Vec<(String, String, String)> {
    now.iter()
        .filter_map(|(name, state)| {
            let was = before
                .iter()
                .find(|(n, _)| n == name)
                .map_or("not_set", |(_, w)| w.as_str());
            (was != state.word()).then(|| (name.clone(), was.to_string(), state.word().to_string()))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(text: &str) -> toml::Table {
        toml::from_str(text).unwrap()
    }

    #[test]
    fn the_overlay_is_parsed_strictly() {
        let l = Limits::parse(Some(&table(
            "max_var_99_usd = 25000\nmax_gross_usd = 400000.0\nmax_factor_share_pct = 60",
        )))
        .unwrap();
        assert_eq!(
            l,
            Limits {
                max_var_99_usd: Some(25_000.0),
                max_gross_usd: Some(400_000.0),
                max_factor_share_pct: Some(60.0)
            }
        );
        assert!(
            Limits::parse(Some(&table("max_var_usd = 1")))
                .unwrap_err()
                .contains("has no key max_var_usd")
        );
        assert!(
            Limits::parse(Some(&table("max_gross_usd = -5")))
                .unwrap_err()
                .contains("positive")
        );
        assert!(
            Limits::parse(Some(&table("max_factor_share_pct = 120")))
                .unwrap_err()
                .contains("over 100")
        );
        assert_eq!(Limits::parse(None).unwrap(), Limits::default());
    }

    #[test]
    fn no_shocks_configured_is_the_eleven_defaults() {
        let s = spot_shocks(None).unwrap();
        assert_eq!(s.len(), 11);
        assert_eq!((s[0], s[5], s[10]), (-0.2, 0.0, 0.2));
        let t = table("max_gross_usd = 1000");
        assert_eq!(spot_shocks(Some(&t)).unwrap(), s);
    }

    #[test]
    fn configured_shocks_are_sorted_and_always_hold_zero() {
        let t = table("spot_shocks = [10, -10, 5]");
        assert!(Limits::parse(Some(&t)).is_ok());
        assert_eq!(spot_shocks(Some(&t)).unwrap(), vec![-0.1, 0.0, 0.05, 0.1]);
    }

    #[test]
    fn a_shock_through_zero_is_refused_naming_it() {
        let why = spot_shocks(Some(&table("spot_shocks = [-100, 10]"))).unwrap_err();
        assert!(why.contains("-100%"), "{why}");
        for bad in [
            "spot_shocks = [-150]",
            "spot_shocks = 5",
            "spot_shocks = [\"5\"]",
            "spot_shocks = [nan]",
        ] {
            assert!(spot_shocks(Some(&table(bad))).is_err(), "{bad}");
        }
    }

    #[test]
    fn the_vega_shock_is_a_positive_number_defaulting_to_five() {
        let t = table("vega_shock_points = 8");
        assert!(Limits::parse(Some(&t)).is_ok());
        assert_eq!(vega_shock_points(Some(&t)), 8.0);
        assert_eq!(vega_shock_points(None), VEGA_SHOCK_DEFAULT);
        for bad in [
            "vega_shock_points = -1",
            "vega_shock_points = 0",
            "vega_shock_points = nan",
            "vega_shock_points = \"5\"",
        ] {
            assert!(Limits::parse(Some(&table(bad))).is_err(), "{bad}");
        }
    }

    #[test]
    fn a_limit_set_in_the_overlay_is_breached_above_it() {
        let s = evaluate(Some(25_000.0), &Ok(30_000.0), None);
        assert_eq!(
            s,
            State::Breached {
                figure: 30_000.0,
                limit: 25_000.0
            }
        );
    }

    #[test]
    fn a_breach_recovers_only_inside_the_band() {
        let was = Some("breached");
        assert_eq!(
            evaluate(Some(100.0), &Ok(98.0), was).word(),
            "breached",
            "under the limit, over 95% of it"
        );
        assert_eq!(evaluate(Some(100.0), &Ok(95.0), was).word(), "within");
        assert_eq!(
            evaluate(Some(100.0), &Ok(98.0), Some("within")).word(),
            "within",
            "the band holds a breach, never makes one"
        );
    }

    #[test]
    fn gross_is_measured_though_var_is_not() {
        let no_history: Result<f64, Vec<Unmeasured>> = Err(vec![Unmeasured::new(
            "NVDA",
            "no daily history for this factor",
        )]);
        let limits = Limits {
            max_var_99_usd: Some(1.0),
            max_gross_usd: Some(1e9),
            max_factor_share_pct: Some(50.0),
        };
        let states = evaluate_all(&limits, [&no_history, &Ok(5_000.0), &no_history], &[]);
        let words: Vec<&str> = states.iter().map(|(_, s)| s.word()).collect();
        assert_eq!(words, vec!["unmeasured", "within", "unmeasured"]);
    }

    #[test]
    fn a_breach_and_its_recovery_are_two_changes() {
        let limits = Limits {
            max_var_99_usd: Some(100.0),
            ..Default::default()
        };
        let none: Result<f64, Vec<Unmeasured>> = Ok(0.0);
        let first = evaluate_all(&limits, [&Ok(50.0), &none, &none], &[]);
        let before: Vec<(String, String)> = first
            .iter()
            .map(|(n, s)| (n.clone(), s.word().to_string()))
            .collect();
        assert_eq!(
            changes(&[], &first),
            vec![("var_99".into(), "not_set".into(), "within".into())]
        );
        let second = evaluate_all(&limits, [&Ok(150.0), &none, &none], &before);
        assert_eq!(
            changes(&before, &second),
            vec![("var_99".into(), "within".into(), "breached".into())]
        );
        let after: Vec<(String, String)> = second
            .iter()
            .map(|(n, s)| (n.clone(), s.word().to_string()))
            .collect();
        let third = evaluate_all(&limits, [&Ok(40.0), &none, &none], &after);
        assert_eq!(
            changes(&after, &third),
            vec![("var_99".into(), "breached".into(), "within".into())]
        );
        assert!(
            changes(&after, &second).is_empty(),
            "no change, nothing published"
        );
    }
}
