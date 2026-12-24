//! **The book by sub-book** (`risk-by-book`): the owner names groups of
//! accounts — `[[risk.books]]` in the configuration, inside `[risk]`, which
//! every other tool holds as written — and each group's gross,
//! net, VaR alone and share of the book's VaR are measured under the book's
//! own Σ, so the shares sum to the book's VaR. Within a group, each
//! strategy on its accounts (an algo, say) is a part with its own gross and
//! VaR alone. The groups are stated in the configuration's order:
//!
//! ```toml
//! [[risk.books]]
//! name = "Options"
//! accounts = ["derive-xyz/*"]        # a venue's every account
//!
//! [[risk.books]]
//! name = "Main"
//! accounts = ["hyperliquid/acct1"]
//! ```
//!
//! An account no group names is in the `other` group, so nothing is left
//! out. With no `[[risk.books]]`, no group is measured.
//!
//! A part's factor the book does not hold (an algo's record of a holding the
//! venue has since closed, offset by the account's remainder) has no price
//! and no place in Σ: it is named as unvalued, and the part is measured on
//! the rest.

use std::collections::BTreeMap;

use galata_quant::var;

use crate::book::{Book, Unmeasured};
use crate::markets::StrategyUnits;
use crate::measure::Risk;

/// The group for an account no group names.
pub const OTHER: &str = "other";

/// The configured groups, in the configuration's order.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Groups(pub Vec<(String, Vec<String>)>);

impl Groups {
    /// `[[risk.books]]`: each entry a group's `name` and its `accounts`,
    /// `venue/alias` or `venue/*`.
    pub fn parse(entries: Option<&toml::Value>) -> Result<Groups, String> {
        let Some(entries) = entries else {
            return Ok(Groups::default());
        };
        let entries = entries
            .as_array()
            .ok_or("[[risk.books]] is a list of tables: name and accounts")?;
        let mut out: Vec<(String, Vec<String>)> = Vec::new();
        for e in entries {
            let name = e
                .get("name")
                .and_then(|n| n.as_str())
                .filter(|n| !n.is_empty())
                .ok_or("[[risk.books]] entry has no name")?;
            if name == OTHER {
                return Err(format!(
                    "[[risk.books]] {OTHER} is the group of accounts no group names"
                ));
            }
            if out.iter().any(|(n, _)| n == name) {
                return Err(format!("[[risk.books]] {name} is named twice"));
            }
            let list = e
                .get("accounts")
                .and_then(|a| a.as_array())
                .ok_or_else(|| format!("[[risk.books]] {name} has no accounts list"))?;
            let mut accounts = Vec::new();
            for a in list {
                let a = a
                    .as_str()
                    .filter(|a| {
                        a.split_once('/')
                            .is_some_and(|(v, x)| !v.is_empty() && !x.is_empty())
                    })
                    .ok_or_else(|| {
                        format!("[[risk.books]] {name}: {a} is not venue/alias or venue/*")
                    })?;
                accounts.push(a.to_string());
            }
            if accounts.is_empty() {
                return Err(format!("[[risk.books]] {name} names no account"));
            }
            out.push((name.to_string(), accounts));
        }
        Ok(Groups(out))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The group naming `venue/account`: the first that does, else [`OTHER`].
    pub fn of(&self, venue: &str, account: &str) -> &str {
        let path = format!("{venue}/{account}");
        self.0
            .iter()
            .find(|(_, accounts)| {
                accounts
                    .iter()
                    .any(|a| *a == path || a.strip_suffix("/*").is_some_and(|v| v == venue))
            })
            .map_or(OTHER, |(name, _)| name.as_str())
    }
}

/// One strategy within a group.
#[derive(Debug, Clone, PartialEq)]
pub struct Part {
    pub strategy: String,
    /// The account it is on, `venue/alias`.
    pub account: String,
    /// Σ|exposure| over its factors, USD, at the book's prices.
    pub gross_usd: f64,
    /// Its signed exposures summed, USD.
    pub net_usd: f64,
    /// Its VaR as if it were the whole book; `None` where Σ is not had.
    pub var_alone_usd: Option<f64>,
    /// Factors it holds that the book does not value.
    pub unvalued: Vec<String>,
}

/// One group's risk.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupRisk {
    pub name: String,
    /// The accounts the configuration names for it, `venue/alias` or
    /// `venue/*`, so a reader can place an account that holds nothing.
    pub configured: Vec<String>,
    /// The accounts in it that hold anything, `venue/alias`.
    pub accounts: Vec<String>,
    /// Σ|exposure| over its holdings before netting, USD.
    pub gross_usd: f64,
    /// Its exposures netted, summed, USD.
    pub net_usd: f64,
    /// Each factor's netted exposure in it, USD.
    pub exposure_usd: BTreeMap<String, f64>,
    /// `None` where the book's VaR is not measured.
    pub var_alone_usd: Option<f64>,
    pub var_share_usd: Option<f64>,
    pub share_pct: Option<f64>,
    pub parts: Vec<Part>,
    /// **Its vega** (`risk-by-book`, "Each sub-book states its vega"): the
    /// venue-stated vega of every option it holds, summed, signed, USD per
    /// volatility point; zero with no option; `None` where an option's vega
    /// is not stated, which [`Self::vega_unmeasured`] names.
    pub vega_usd: Option<f64>,
    /// Each option whose vega the venue does not state, and why.
    pub vega_unmeasured: Vec<Unmeasured>,
}

/// The groups' risk, or why none is stated.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Books {
    pub groups: Vec<GroupRisk>,
    pub unmeasured: Vec<Unmeasured>,
}

/// **Each sub-book's vega**, from the book's holdings: every option's
/// venue-stated vega per unit times its signed units, summed per group. A
/// group holding no option keeps zero; one holding an option with no stated
/// vega states none, and names the option.
pub fn add_vega(books: &mut Books, groups: &Groups, holdings: &[galata_book::holdings::Holding]) {
    for h in holdings {
        if h.leg != galata_book::holdings::Leg::Option {
            continue;
        }
        let name = groups.of(&h.venue, &h.account);
        let Some(g) = books.groups.iter_mut().find(|g| g.name == name) else {
            continue;
        };
        match h.vega {
            Some(vega) => {
                if let Some(sum) = g.vega_usd.as_mut() {
                    *sum += h.amount * vega;
                }
            }
            None => {
                g.vega_usd = None;
                g.vega_unmeasured
                    .push(Unmeasured::new(h.name(), "the venue states no vega for it"));
            }
        }
    }
}

/// **Each group's risk**, from the book's legs, the book's Σ, the factors'
/// prices and each account's strategies' units (`venue/alias` → units).
pub fn measure(
    groups: &Groups,
    book: &Book,
    risk: &Result<Risk, Vec<Unmeasured>>,
    prices: &BTreeMap<String, f64>,
    units: &BTreeMap<String, StrategyUnits>,
) -> Books {
    if groups.is_empty() {
        return Books::default();
    }
    // Each group's legs: gross, accounts, and netted exposure by factor.
    let mut order: Vec<String> = groups.0.iter().map(|(n, _)| n.clone()).collect();
    let mut by: BTreeMap<String, GroupRisk> = BTreeMap::new();
    let empty = |name: &str| GroupRisk {
        name: name.to_string(),
        configured: groups
            .0
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, a)| a.clone())
            .unwrap_or_default(),
        accounts: Vec::new(),
        gross_usd: 0.0,
        net_usd: 0.0,
        exposure_usd: BTreeMap::new(),
        var_alone_usd: None,
        var_share_usd: None,
        share_pct: None,
        parts: Vec::new(),
        vega_usd: Some(0.0),
        vega_unmeasured: Vec::new(),
    };
    // Every configured group is stated, holding or not.
    for (name, _) in &groups.0 {
        by.insert(name.clone(), empty(name));
    }
    for (factor, b) in &book.breakdown {
        for leg in &b.legs {
            let name = groups.of(&leg.venue, &leg.account).to_string();
            if name == OTHER && !order.iter().any(|n| n == OTHER) {
                order.push(OTHER.to_string());
            }
            let g = by.entry(name.clone()).or_insert_with(|| empty(&name));
            let path = format!("{}/{}", leg.venue, leg.account);
            if !g.accounts.contains(&path) {
                g.accounts.push(path);
            }
            g.gross_usd += leg.usd.abs();
            *g.exposure_usd.entry(factor.clone()).or_default() += leg.usd;
        }
    }
    // Each account's strategies, as parts of the account's group.
    for (path, account) in units {
        let Some((venue, alias)) = path.split_once('/') else {
            continue;
        };
        let name = groups.of(venue, alias).to_string();
        for (strategy, held) in account {
            let Ok(held) = held else { continue };
            let mut part = Part {
                strategy: strategy.clone(),
                account: path.clone(),
                gross_usd: 0.0,
                net_usd: 0.0,
                var_alone_usd: None,
                unvalued: Vec::new(),
            };
            let mut any = false;
            for (factor, u) in held {
                if u.abs() < 1e-12 {
                    continue;
                }
                any = true;
                match prices.get(factor) {
                    Some(p) if book.exposures.contains_key(factor) => {
                        part.gross_usd += (u * p).abs();
                        part.net_usd += u * p;
                    }
                    _ => part.unvalued.push(factor.clone()),
                }
            }
            if any {
                if name == OTHER && !order.iter().any(|n| n == OTHER) {
                    order.push(OTHER.to_string());
                }
                by.entry(name.clone())
                    .or_insert_with(|| empty(&name))
                    .parts
                    .push(part);
            }
        }
    }
    let mut out = Books::default();
    for g in by.values_mut() {
        g.exposure_usd.retain(|_, x| x.abs() > 1e-9);
        g.net_usd = g.exposure_usd.values().sum();
    }
    // Under the book's Σ, each group's VaR alone and share, and each part's
    // VaR alone.
    match risk {
        Ok(r) if book.unmeasured.is_empty() => {
            let vector =
                |x: &dyn Fn(&str) -> f64| -> Vec<f64> { r.factors.iter().map(|f| x(f)).collect() };
            let total = vector(&|f| book.exposures.get(f).copied().unwrap_or(0.0));
            let names: Vec<String> = order
                .iter()
                .filter(|n| by.contains_key(*n))
                .cloned()
                .collect();
            let ws: Vec<Vec<f64>> = names
                .iter()
                .map(|n| vector(&|f| by[n].exposure_usd.get(f).copied().unwrap_or(0.0)))
                .collect();
            match var::grouped(&r.sigma, &total, &ws, var::Z99) {
                Ok(gs) => {
                    for (n, gv) in names.iter().zip(gs) {
                        let g = by.get_mut(n).expect("named");
                        g.var_alone_usd = Some(gv.alone);
                        g.var_share_usd = Some(gv.share);
                        g.share_pct = (r.var_99_usd > 0.0).then(|| 100.0 * gv.share / r.var_99_usd);
                    }
                }
                Err(e) => out.unmeasured.push(Unmeasured::new("the books", e.reason)),
            }
            for g in by.values_mut() {
                let account_units = |p: &Part| {
                    units
                        .get(&p.account)
                        .and_then(|a| a.get(&p.strategy))
                        .and_then(|u| u.as_ref().ok())
                };
                let ps: Vec<Vec<f64>> = g
                    .parts
                    .iter()
                    .map(|p| {
                        let held = account_units(p);
                        vector(&|f| {
                            held.and_then(|h| h.get(f))
                                .zip(prices.get(f))
                                .map_or(0.0, |(u, p)| u * p)
                        })
                    })
                    .collect();
                if let Ok(gs) = var::grouped(&r.sigma, &total, &ps, var::Z99) {
                    for (p, gv) in g.parts.iter_mut().zip(gs) {
                        p.var_alone_usd = Some(gv.alone);
                    }
                }
            }
        }
        Ok(_) => out.unmeasured.extend(book.unmeasured.iter().cloned()),
        Err(why) => out.unmeasured.extend(why.iter().cloned()),
    }
    for n in &order {
        if let Some(g) = by.remove(n) {
            out.groups.push(g);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::assets::Assets;
    use crate::book::{Holding, Leg, book};

    fn holding(venue: &str, account: &str, instrument: &str, amount: f64) -> Holding {
        Holding {
            venue: venue.into(),
            account: account.into(),
            underlying: Some(instrument.into()),
            instrument: instrument.into(),
            leg: Leg::Perp,
            amount,
            ..Default::default()
        }
    }

    fn prices() -> BTreeMap<String, f64> {
        [("BTC".to_string(), 50_000.0), ("ETH".to_string(), 2_000.0)].into()
    }

    /// BTC 2% and ETH 3% daily, correlated 0.8.
    fn risk(b: &Book) -> Result<Risk, Vec<Unmeasured>> {
        let (v1, v2, rho) = (0.02, 0.03, 0.8);
        let sigma = nalgebra::DMatrix::from_row_slice(
            2,
            2,
            &[v1 * v1, rho * v1 * v2, rho * v1 * v2, v2 * v2],
        );
        let factors = vec!["BTC".to_string(), "ETH".to_string()];
        let w: Vec<f64> = factors
            .iter()
            .map(|f| b.exposures.get(f).copied().unwrap_or(0.0))
            .collect();
        Ok(Risk {
            var_99_usd: var::parametric(&sigma, &w, var::Z99).unwrap(),
            factors,
            sigma,
            ..Risk::default()
        })
    }

    fn parse(text: &str) -> Result<Groups, String> {
        let doc: toml::Table = toml::from_str(text).unwrap();
        Groups::parse(doc.get("risk").and_then(|r| r.get("books")))
    }

    fn groups() -> Groups {
        parse(
            r#"
            [[risk.books]]
            name = "Main"
            accounts = ["hyperliquid/a1"]
            [[risk.books]]
            name = "Algo"
            accounts = ["hyperliquid/a2"]
        "#,
        )
        .unwrap()
    }

    #[test]
    fn each_group_is_measured_and_the_shares_sum_to_the_books_var() {
        let held = [
            holding("hyperliquid", "a1", "BTC", 1.0),
            holding("hyperliquid", "a2", "BTC", -0.2),
            holding("hyperliquid", "a2", "ETH", 5.0),
            holding("hyperliquid", "s3", "ETH", 2.0),
        ];
        let b = book(&held, &prices(), &Assets::default());
        let r = risk(&b);
        let units: BTreeMap<String, StrategyUnits> = [(
            "hyperliquid/a2".to_string(),
            [
                (
                    "algo1".to_string(),
                    Ok([
                        ("BTC".to_string(), -0.2),
                        ("ETH".to_string(), 5.0),
                        ("GOLD".to_string(), 0.01),
                    ]
                    .into()),
                ),
                (
                    "hyperliquid".to_string(),
                    Ok([("GOLD".to_string(), -0.01)].into()),
                ),
            ]
            .into(),
        )]
        .into();
        let out = measure(&groups(), &b, &r, &prices(), &units);
        assert!(out.unmeasured.is_empty(), "{:?}", out.unmeasured);
        let names: Vec<&str> = out.groups.iter().map(|g| g.name.as_str()).collect();
        assert_eq!(
            names,
            ["Main", "Algo", OTHER],
            "configured order, then other"
        );
        let algo = &out.groups[1];
        assert_eq!(algo.gross_usd, 10_000.0 + 10_000.0);
        assert_eq!(algo.net_usd, -10_000.0 + 10_000.0);
        let sum: f64 = out.groups.iter().map(|g| g.var_share_usd.unwrap()).sum();
        assert!((sum - r.as_ref().unwrap().var_99_usd).abs() < 1e-6);
        // The algo's part: GOLD unvalued, the rest measured.
        let p = algo.parts.iter().find(|p| p.strategy == "algo1").unwrap();
        assert_eq!(p.unvalued, ["GOLD"]);
        assert_eq!(p.gross_usd, 20_000.0);
        assert!((p.var_alone_usd.unwrap() - algo.var_alone_usd.unwrap()).abs() < 1e-6);
        assert_eq!(out.groups[2].accounts, ["hyperliquid/s3"]);
    }

    #[test]
    fn no_groups_measure_nothing_and_a_bad_entry_is_refused() {
        let b = book(
            &[holding("hyperliquid", "a1", "BTC", 1.0)],
            &prices(),
            &Assets::default(),
        );
        assert_eq!(
            measure(
                &Groups::default(),
                &b,
                &risk(&b),
                &prices(),
                &BTreeMap::new()
            ),
            Books::default()
        );
        assert!(parse("[[risk.books]]\nname = \"Main\"\naccounts = [\"a1\"]").is_err());
        assert!(parse("[[risk.books]]\nname = \"other\"\naccounts = [\"x/y\"]").is_err());
        assert!(
            parse("[risk.books]\nMain = [\"x/y\"]").is_err(),
            "a table, not a list"
        );
    }

    #[test]
    fn the_books_sit_in_risk_beside_its_limits() {
        let doc: toml::Table = toml::from_str(
            "[risk]\nmax_gross_usd = 10\n[[risk.books]]\nname = \"Main\"\naccounts = [\"hyperliquid/a1\"]\n",
        )
        .unwrap();
        let risk = doc.get("risk").and_then(|r| r.as_table());
        assert!(
            crate::limits::Limits::parse(risk).is_ok(),
            "the limits read past the books"
        );
        assert_eq!(
            Groups::parse(risk.and_then(|r| r.get("books"))).unwrap().0[0].0,
            "Main"
        );
    }

    #[test]
    fn a_name_twice_and_an_entry_with_no_accounts_are_refused_naming_it() {
        let twice = parse(
            "[[risk.books]]\nname = \"Main\"\naccounts = [\"x/a\"]\n[[risk.books]]\nname = \"Main\"\naccounts = [\"x/b\"]",
        )
        .unwrap_err();
        assert!(twice.contains("Main is named twice"), "{twice}");
        let empty = parse("[[risk.books]]\nname = \"Main\"\naccounts = []").unwrap_err();
        assert!(empty.contains("Main names no account"), "{empty}");
        let missing = parse("[[risk.books]]\nname = \"Main\"").unwrap_err();
        assert!(missing.contains("Main has no accounts list"), "{missing}");
    }

    fn option(account: &str, amount: f64, vega: Option<f64>) -> galata_book::holdings::Holding {
        galata_book::holdings::Holding {
            venue: "derive-xyz".into(),
            account: account.into(),
            underlying: Some("ETH".into()),
            instrument: "ETH-20261225-2000-C".into(),
            leg: galata_book::holdings::Leg::Option,
            amount,
            delta: Some(0.5),
            vega,
            ..Default::default()
        }
    }

    #[test]
    fn each_sub_book_states_its_options_vega_and_zero_without_one() {
        // risk-by-book: "Options in one sub-book".
        let g = parse(
            "[[risk.books]]\nname = \"Options\"\naccounts = [\"derive-xyz/*\"]\n[[risk.books]]\nname = \"Main\"\naccounts = [\"hyperliquid/a1\"]",
        )
        .unwrap();
        let held = [
            option("o1", 2.0, Some(3.5)),
            option("o2", -1.0, Some(1.5)),
            holding("hyperliquid", "a1", "BTC", 1.0),
        ];
        let b = book(&held, &prices(), &Assets::default());
        let mut out = measure(&g, &b, &risk(&b), &prices(), &BTreeMap::new());
        add_vega(&mut out, &g, &held);
        let of = |n: &str| out.groups.iter().find(|x| x.name == n).unwrap().clone();
        assert_eq!(of("Options").vega_usd, Some(2.0 * 3.5 - 1.5));
        assert_eq!(of("Main").vega_usd, Some(0.0));
    }

    #[test]
    fn an_option_with_no_stated_vega_leaves_its_sub_book_with_none_naming_it() {
        // risk-by-book: "A vega not stated".
        let g = parse("[[risk.books]]\nname = \"Options\"\naccounts = [\"derive-xyz/*\"]").unwrap();
        let held = [option("o1", 2.0, Some(3.5)), option("o2", 1.0, None)];
        let b = book(&held, &prices(), &Assets::default());
        let mut out = measure(&g, &b, &risk(&b), &prices(), &BTreeMap::new());
        add_vega(&mut out, &g, &held);
        let options = &out.groups[0];
        assert_eq!(options.vega_usd, None);
        assert_eq!(options.vega_unmeasured.len(), 1);
        assert!(
            options.vega_unmeasured[0].what.contains("o2"),
            "{:?}",
            options.vega_unmeasured
        );
        // Published so: no vega, and the option named.
        let mut m = serde_json::json!({});
        crate::message::add_books(&mut m, &out);
        assert_eq!(m["books"][0]["vega_usd"], serde_json::Value::Null);
        assert!(
            m["books"][0]["vega_unmeasured"][0]["what"]
                .as_str()
                .unwrap()
                .contains("o2")
        );
    }

    #[test]
    fn a_venues_every_account_is_named_by_a_star() {
        let g = parse("[[risk.books]]\nname = \"Options\"\naccounts = [\"derive-xyz/*\"]").unwrap();
        assert_eq!(g.of("derive-xyz", "s9"), "Options");
        assert_eq!(g.of("hyperliquid", "s9"), OTHER);
    }
}
