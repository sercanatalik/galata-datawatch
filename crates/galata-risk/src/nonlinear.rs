//! **The book's options, measured beyond their stress losses** (`option-risk`,
//! design D1–D6).
//!
//! For each underlying holding options:
//!
//! - **USD greeks now**, from the venue-stated position greeks and the
//!   factor's mark S: delta $ = Σ amount·δ·S, gamma $ per 1% = Σ amount·Γ·S²·
//!   0.01, vega $ per point = Σ amount·vega, theta $ per day = Σ amount·θ;
//! - **a spot ladder and a gamma ladder**, from galata-quant's revaluation:
//!   at shock s the spot is S·(1+s) and each option's forward F·(1+s), its
//!   IV, expiry and discount held (sticky strike). The net delta adds the
//!   factor's perpetual and spot units, which move linearly;
//! - **the nearest expiries**, each with its contracts and USD greeks.
//!
//! An option is revalued from its newest pricing (IV and forward, at most two
//! minutes old), its reference data (strike, right, expiry time) and its
//! expiry's discount, implied by the held options' own marks (design D5).
//! **An underlying any of whose live options cannot be revalued states no
//! ladder and no expiries**, naming each such option: a ladder missing a leg
//! would understate the risk it exists to show. An option past its expiry
//! awaits settlement and is left out. Nothing here reads galata-markets: the
//! inputs are arguments.

use std::collections::BTreeMap;

use galata_quant::option::{self as q, Right};

use crate::assets::Assets;
use crate::book::{self, Holding, Leg, Unmeasured};
use crate::markets::{OptionQuote, Reference};

/// How old an option's pricing may be and still revalue it, micros.
pub const FRESH_MICROS: i64 = 120_000_000;

/// The nearest expiries listed per underlying when none are configured.
pub const EXPIRIES_SHOWN: usize = 3;

/// A day count's year, in micros: galata-quant's greeks are per 365 days.
const YEAR_MICROS: f64 = 365.0 * 86_400.0 * 1e6;

/// An option worth at least this share of its forward implies a discount.
const DISCOUNT_FLOOR: f64 = 0.001;

/// What the measure reads, all of it already fetched.
pub struct Inputs<'a> {
    pub holdings: &'a [Holding],
    /// Each factor's mark, USD: the price the VaR uses.
    pub prices: &'a BTreeMap<String, f64>,
    pub assets: &'a Assets,
    /// Each option's newest pricing, by its venue name.
    pub quotes: &'a BTreeMap<String, OptionQuote>,
    /// Each option's reference data, by its venue name.
    pub references: &'a BTreeMap<String, Reference>,
    /// The ladders' relative shocks, sorted, holding 0.
    pub shocks: &'a [f64],
    /// How many expiries to list per underlying.
    pub expiries_shown: usize,
    pub now_micros: i64,
}

/// Delta, gamma, vega and theta in USD; each `None` when an option states no
/// such greek, or the factor has no mark.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct UsdGreeks {
    pub delta: Option<f64>,
    /// Per 1% move of spot.
    pub gamma_1pct: Option<f64>,
    /// Per volatility point.
    pub vega_point: Option<f64>,
    /// Per day.
    pub theta_day: Option<f64>,
}

impl UsdGreeks {
    fn zero() -> UsdGreeks {
        UsdGreeks {
            delta: Some(0.0),
            gamma_1pct: Some(0.0),
            vega_point: Some(0.0),
            theta_day: Some(0.0),
        }
    }

    fn add(self, o: UsdGreeks) -> UsdGreeks {
        let sum = |a: Option<f64>, b: Option<f64>| Some(a? + b?);
        UsdGreeks {
            delta: sum(self.delta, o.delta),
            gamma_1pct: sum(self.gamma_1pct, o.gamma_1pct),
            vega_point: sum(self.vega_point, o.vega_point),
            theta_day: sum(self.theta_day, o.theta_day),
        }
    }
}

/// The spot and gamma ladders, each array aligned to the shocks.
#[derive(Debug, Clone, PartialEq)]
pub struct Ladder {
    pub spot: Vec<f64>,
    pub options_delta_usd: Vec<f64>,
    pub net_delta_usd: Vec<f64>,
    pub pnl_usd: Vec<f64>,
    pub gamma_1pct_usd: Vec<f64>,
    /// The venue-stated delta $ of exactly the options revalued, beside the
    /// revalued delta $ at 0 (design D2); `None` where one states no delta.
    pub venue_delta_usd: Option<f64>,
}

/// One expiry's options.
#[derive(Debug, Clone, PartialEq)]
pub struct Expiry {
    pub expiry_micros: i64,
    pub left_seconds: i64,
    /// Net contracts: the signed amounts' sum.
    pub contracts: f64,
    pub greeks: UsdGreeks,
}

/// One underlying's options.
#[derive(Debug, Clone, PartialEq)]
pub struct Underlying {
    pub factor: String,
    pub mark: Option<f64>,
    pub greeks: UsdGreeks,
    /// `None` when [`Underlying::unmeasured`] says why.
    pub ladder: Option<Ladder>,
    pub expiries: Option<Vec<Expiry>>,
    pub unmeasured: Vec<Unmeasured>,
}

/// An option held past its expiry, awaiting settlement.
#[derive(Debug, Clone, PartialEq)]
pub struct Settling {
    pub name: String,
    pub amount: f64,
}

/// The book's options, measured.
#[derive(Debug, Clone, PartialEq)]
pub struct OptionRisk {
    pub shocks: Vec<f64>,
    pub underlyings: Vec<Underlying>,
    pub totals: UsdGreeks,
    pub awaiting_settlement: Vec<Settling>,
    /// The discount each expiry was revalued at.
    pub discounts: BTreeMap<i64, f64>,
}

/// An option ready to revalue.
struct Live<'a> {
    holding: &'a Holding,
    reference: &'a Reference,
    quote: &'a OptionQuote,
    expiry_years: f64,
}

impl Live<'_> {
    fn right(&self) -> Right {
        if self.reference.call {
            Right::Call
        } else {
            Right::Put
        }
    }
}

/// An option's USD greeks at mark `s`, from its venue-stated greeks: the
/// arithmetic is galata-quant's (`consolidate-valuation`).
fn greeks_of(h: &Holding, s: Option<f64>) -> UsdGreeks {
    let Some(s) = s else {
        return UsdGreeks::default();
    };
    let g = galata_quant::valuation::usd_greeks(
        h.amount,
        galata_quant::valuation::Greeks {
            delta: h.delta,
            gamma: h.gamma,
            vega: h.vega,
            theta: h.theta,
        },
        s,
    );
    UsdGreeks {
        delta: g.delta,
        gamma_1pct: g.gamma_1pct,
        vega_point: g.vega_point,
        theta_day: g.theta_day,
    }
}

fn age(micros: i64) -> String {
    let s = micros / 1_000_000;
    if s >= 120 {
        format!("{} min", s / 60)
    } else {
        format!("{s} s")
    }
}

/// The book's options, measured (design D1).
pub fn measure(i: &Inputs) -> OptionRisk {
    // Options by factor; a holding whose factor cannot be read is already the
    // book's reason.
    let mut by: BTreeMap<String, Vec<&Holding>> = BTreeMap::new();
    for h in i.holdings.iter().filter(|h| h.leg == Leg::Option) {
        if let Ok(Some(f)) = book::factor(h, i.assets) {
            by.entry(f).or_default().push(h);
        }
    }

    let mut awaiting_settlement = Vec::new();
    // Every live option's terms and pricing, or why it has none.
    let mut live: BTreeMap<String, Vec<Live>> = BTreeMap::new();
    let mut missing: BTreeMap<String, Vec<Unmeasured>> = BTreeMap::new();
    for (factor, options) in &by {
        for h in options {
            let Some(reference) = i.references.get(&h.instrument) else {
                missing
                    .entry(factor.clone())
                    .or_default()
                    .push(Unmeasured::new(
                        h.name(),
                        "capture has recorded no reference data for it",
                    ));
                continue;
            };
            if reference.expiry_micros <= i.now_micros {
                awaiting_settlement.push(Settling {
                    name: h.name(),
                    amount: h.amount,
                });
                continue;
            }
            let Some(quote) = i.quotes.get(&h.instrument) else {
                missing
                    .entry(factor.clone())
                    .or_default()
                    .push(Unmeasured::new(
                        h.name(),
                        "capture serves no pricing for it",
                    ));
                continue;
            };
            let old = i.now_micros - quote.at_micros;
            if old > FRESH_MICROS {
                missing
                    .entry(factor.clone())
                    .or_default()
                    .push(Unmeasured::new(
                        h.name(),
                        format!("its pricing is {} old", age(old)),
                    ));
                continue;
            }
            live.entry(factor.clone()).or_default().push(Live {
                holding: h,
                reference,
                quote,
                expiry_years: (reference.expiry_micros - i.now_micros) as f64 / YEAR_MICROS,
            });
        }
    }

    let discounts = discounts(live.values().flatten());

    let mut underlyings = Vec::new();
    let mut totals = UsdGreeks::zero();
    for (factor, options) in &by {
        let mark = i.prices.get(factor).copied();
        let mut unmeasured = missing.remove(factor).unwrap_or_default();
        // Whether every live option can be revalued: a reason found so far
        // (no reference, no pricing, pricing too old) says it cannot.
        let mut revaluable = unmeasured.is_empty();
        let greeks = options
            .iter()
            .fold(UsdGreeks::zero(), |acc, h| acc.add(greeks_of(h, mark)));
        if mark.is_none() {
            unmeasured.push(Unmeasured::new(factor.clone(), "no price for its factor"));
            revaluable = false;
        }
        for h in options {
            for (greek, v) in [
                ("delta", h.delta),
                ("gamma", h.gamma),
                ("vega", h.vega),
                ("theta", h.theta),
            ] {
                if v.is_none() {
                    unmeasured.push(Unmeasured::new(
                        h.name(),
                        format!("its venue states no {greek} for it"),
                    ));
                }
            }
        }
        totals = totals.add(greeks);

        let options_live: &[Live] = live.get(factor).map(Vec::as_slice).unwrap_or(&[]);
        let legs: Vec<q::Leg> = options_live
            .iter()
            .map(|o| q::Leg {
                amount: o.holding.amount,
                right: o.right(),
                strike: o.reference.strike,
                expiry: o.expiry_years,
                vol: o.quote.iv,
                forward: o.quote.forward,
                discount: discounts
                    .get(&o.reference.expiry_micros)
                    .copied()
                    .unwrap_or(1.0),
            })
            .collect();
        // Each leg priced today first, so a refusal names its option.
        for (o, leg) in options_live.iter().zip(&legs) {
            if let Err(e) = q::black76(
                leg.right,
                leg.forward,
                leg.strike,
                leg.expiry,
                leg.vol,
                leg.discount,
            ) {
                unmeasured.push(Unmeasured::new(o.holding.name(), e.reason));
                revaluable = false;
            }
        }
        let linear = linear_units(i.holdings, factor, i.assets);
        let linear = match linear {
            Ok(u) => Some(u),
            Err(why) => {
                unmeasured.extend(why);
                None
            }
        };
        // A greek the venue does not state spoils that USD greek only:
        // revaluation does not read the venue's greeks.
        let (ladder, expiries) = match (mark, linear, revaluable) {
            (Some(s), Some(units), true) => (
                ladder(&legs, i.shocks, s, units).map(|mut l| {
                    l.venue_delta_usd = options_live
                        .iter()
                        .map(|o| o.holding.delta.map(|d| o.holding.amount * d * s))
                        .sum();
                    l
                }),
                Some(nearest(options_live, mark, i.now_micros, i.expiries_shown)),
            ),
            _ => (None, None),
        };
        unmeasured.sort();
        underlyings.push(Underlying {
            factor: factor.clone(),
            mark,
            greeks,
            ladder,
            expiries,
            unmeasured,
        });
    }
    awaiting_settlement.sort_by(|a, b| a.name.cmp(&b.name));
    OptionRisk {
        shocks: i.shocks.to_vec(),
        underlyings,
        totals: if by.is_empty() {
            UsdGreeks::default()
        } else {
            totals
        },
        awaiting_settlement,
        discounts,
    }
}

/// The perpetual and spot units held on `factor`: they move linearly.
fn linear_units(
    holdings: &[Holding],
    factor: &str,
    assets: &Assets,
) -> Result<f64, Vec<Unmeasured>> {
    let mut sum = 0.0;
    let mut why = Vec::new();
    for h in holdings
        .iter()
        .filter(|h| matches!(h.leg, Leg::Perp | Leg::Spot))
    {
        if book::factor(h, assets).ok().flatten().as_deref() != Some(factor) {
            continue;
        }
        match book::units(h) {
            Ok(u) => sum += u,
            Err(e) => why.push(e),
        }
    }
    if why.is_empty() { Ok(sum) } else { Err(why) }
}

/// Each expiry's discount, implied by its live options' marks (design D5);
/// the median and its bounds are galata-quant's (`consolidate-valuation`).
fn discounts<'a>(options: impl Iterator<Item = &'a Live<'a>>) -> BTreeMap<i64, f64> {
    let mut marked: BTreeMap<i64, Vec<galata_quant::valuation::Marked>> = BTreeMap::new();
    for o in options {
        marked.entry(o.reference.expiry_micros).or_default();
        let Some(mark) = o.quote.mark else { continue };
        let Ok(p) = q::black76(
            o.right(),
            o.quote.forward,
            o.reference.strike,
            o.expiry_years,
            o.quote.iv,
            1.0,
        ) else {
            continue;
        };
        marked.entry(o.reference.expiry_micros).or_default().push(
            galata_quant::valuation::Marked {
                mark,
                value: p.value,
                forward: o.quote.forward,
            },
        );
    }
    marked
        .into_iter()
        .map(|(expiry, options)| {
            (
                expiry,
                galata_quant::valuation::implied_discount(&options, DISCOUNT_FLOOR),
            )
        })
        .collect()
}

/// The spot and gamma ladders, or `None` when galata-quant refuses the grid
/// (its legs were each priced already, so this does not happen).
fn ladder(legs: &[q::Leg], shocks: &[f64], s: f64, linear_units: f64) -> Option<Ladder> {
    let grid = q::revalue(legs, shocks).ok()?;
    let at_zero = grid.iter().find(|g| g.shock == 0.0)?.total.value;
    let mut out = Ladder {
        spot: Vec::new(),
        options_delta_usd: Vec::new(),
        net_delta_usd: Vec::new(),
        pnl_usd: Vec::new(),
        gamma_1pct_usd: Vec::new(),
        venue_delta_usd: None,
    };
    for g in &grid {
        let spot = s * (1.0 + g.shock);
        out.spot.push(spot);
        out.options_delta_usd.push(g.total.delta * spot);
        out.net_delta_usd
            .push((g.total.delta + linear_units) * spot);
        out.pnl_usd
            .push(g.total.value - at_zero + linear_units * s * g.shock);
        out.gamma_1pct_usd.push(g.total.gamma * spot * spot * 0.01);
    }
    Some(out)
}

/// How recently the venue's greeks must have been read for its delta $ to be
/// compared with the revalued one, micros. Derive's `position_state` is read
/// every `snapshot_secs` (300 deployed), and between two reads its delta is
/// the one of the last read while the revaluation follows the market: compared
/// regardless, the two drifted apart until each read and the warning fired on
/// nearly every measurement (measured 2026-12-02: the gap averaged about 0%
/// an hour, flipped sign, and closed at each read).
pub const VENUE_GREEKS_FRESH_MICROS: i64 = 30_000_000;

/// The venue's delta $ and the revalued one agree within this share of the
/// venue's, or within [`DELTA_AGREE_FLOOR_USD`], whichever is larger.
/// Measured 2026-12-02 on the first measurement after each read: a median gap
/// of 2.5%, 7% at the 90th percentile, from the venue's own forward and
/// volatility beside capture's. What the comparison is for — a convention
/// drifting, a per-contract figure taken for a position's, a sign — is a
/// gap of a multiple, not of a few percent.
pub const DELTA_AGREE_SHARE: f64 = 0.05;

/// The smallest gap, USD, that counts as a disagreement: a book's options
/// nearly flat in delta would otherwise disagree on every cent.
pub const DELTA_AGREE_FLOOR_USD: f64 = 100.0;

/// What comparing the venue's delta $ with the revalued one finds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeltaCheck {
    /// The venue's greeks were read too long ago, or when is not known: a
    /// gap would say how far the market moved since, so none is judged.
    Stale,
    Agrees,
    Differs,
}

/// Compare the venue's delta $ with the revalued one (design D2), only when
/// the oldest read of the venue's greeks behind it is fresh.
pub fn delta_check(
    venue: f64,
    revalued: f64,
    oldest_read_micros: Option<i64>,
    now: i64,
) -> DeltaCheck {
    match oldest_read_micros {
        Some(read) if now - read <= VENUE_GREEKS_FRESH_MICROS => {}
        _ => return DeltaCheck::Stale,
    }
    let tolerance = DELTA_AGREE_FLOOR_USD.max(DELTA_AGREE_SHARE * venue.abs());
    if (revalued - venue).abs() > tolerance {
        DeltaCheck::Differs
    } else {
        DeltaCheck::Agrees
    }
}

/// The nearest `shown` expiries of the live options, each with its contracts
/// and USD greeks.
fn nearest(options: &[Live], mark: Option<f64>, now: i64, shown: usize) -> Vec<Expiry> {
    let mut by: BTreeMap<i64, Expiry> = BTreeMap::new();
    for o in options {
        let e = by.entry(o.reference.expiry_micros).or_insert(Expiry {
            expiry_micros: o.reference.expiry_micros,
            left_seconds: (o.reference.expiry_micros - now) / 1_000_000,
            contracts: 0.0,
            greeks: UsdGreeks::zero(),
        });
        e.contracts += o.holding.amount;
        e.greeks = e.greeks.add(greeks_of(o.holding, mark));
    }
    by.into_values().take(shown).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_795_900_000_000_000;

    #[test]
    fn a_venue_delta_read_long_ago_is_not_judged() {
        // A 20% gap five minutes after the read is the market moving.
        let read = NOW - 300_000_000;
        assert_eq!(
            delta_check(-1_000.0, -1_200.0, Some(read), NOW),
            DeltaCheck::Stale
        );
        assert_eq!(
            delta_check(-1_000.0, -1_200.0, None, NOW),
            DeltaCheck::Stale
        );
        // At the edge it still counts as fresh.
        let edge = NOW - VENUE_GREEKS_FRESH_MICROS;
        assert_eq!(
            delta_check(-1_000.0, -1_200.0, Some(edge), NOW),
            DeltaCheck::Differs
        );
    }

    #[test]
    fn a_fresh_venue_delta_agrees_within_the_share_or_the_floor() {
        let read = Some(NOW - 5_000_000);
        // Within 5% of a large figure.
        assert_eq!(
            delta_check(-10_000.0, -10_400.0, read, NOW),
            DeltaCheck::Agrees
        );
        assert_eq!(
            delta_check(-10_000.0, -10_600.0, read, NOW),
            DeltaCheck::Differs
        );
        // Near flat: the floor, not a share of nearly nothing.
        assert_eq!(delta_check(3.0, 80.0, read, NOW), DeltaCheck::Agrees);
        assert_eq!(delta_check(3.0, 150.0, read, NOW), DeltaCheck::Differs);
        // A sign taken the wrong way is a multiple, and differs.
        assert_eq!(
            delta_check(-1_500.0, 1_500.0, read, NOW),
            DeltaCheck::Differs
        );
    }
    const DAY: i64 = 86_400_000_000;

    fn option(name: &str, amount: f64, greeks: [f64; 4]) -> Holding {
        Holding {
            option: None,
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            underlying: Some("ETH".into()),
            instrument: name.into(),
            leg: Leg::Option,
            amount,
            delta: Some(greeks[0]),
            gamma: Some(greeks[1]),
            vega: Some(greeks[2]),
            theta: Some(greeks[3]),
        }
    }

    fn perp(name: &str, amount: f64) -> Holding {
        Holding {
            venue: "derive-xyz".into(),
            account: "sub1".into(),
            underlying: Some("ETH".into()),
            instrument: name.into(),
            leg: Leg::Perp,
            amount,
            delta: Some(1.0),
            ..Default::default()
        }
    }

    fn reference(strike: f64, call: bool, days: i64) -> Reference {
        Reference {
            strike,
            call,
            expiry_micros: NOW + days * DAY,
        }
    }

    /// A quote whose mark is the option's value at discount `d`.
    fn quote(r: &Reference, iv: f64, forward: f64, d: f64) -> OptionQuote {
        let right = if r.call { Right::Call } else { Right::Put };
        let t = (r.expiry_micros - NOW) as f64 / YEAR_MICROS;
        let value = q::black76(right, forward, r.strike, t, iv, d)
            .map(|p| p.value)
            .ok();
        OptionQuote {
            iv,
            forward,
            at_micros: NOW - 1_000_000,
            mark: value,
            delta: None,
        }
    }

    struct Book {
        holdings: Vec<Holding>,
        prices: BTreeMap<String, f64>,
        quotes: BTreeMap<String, OptionQuote>,
        references: BTreeMap<String, Reference>,
        shocks: Vec<f64>,
    }

    impl Book {
        fn new() -> Book {
            Book {
                holdings: Vec::new(),
                prices: [("ETH".to_string(), 2000.0), ("BTC".to_string(), 60_000.0)].into(),
                quotes: BTreeMap::new(),
                references: BTreeMap::new(),
                shocks: vec![-0.1, 0.0, 0.1],
            }
        }

        /// An option held and captured: reference, and a fresh quote.
        fn captured(&mut self, h: Holding, r: Reference, iv: f64, forward: f64, d: f64) {
            self.quotes
                .insert(h.instrument.clone(), quote(&r, iv, forward, d));
            self.references.insert(h.instrument.clone(), r);
            self.holdings.push(h);
        }

        fn measure(&self) -> OptionRisk {
            let assets = Assets::parse(None).unwrap();
            measure(&Inputs {
                holdings: &self.holdings,
                prices: &self.prices,
                assets: &assets,
                quotes: &self.quotes,
                references: &self.references,
                shocks: &self.shocks,
                expiries_shown: EXPIRIES_SHOWN,
                now_micros: NOW,
            })
        }
    }

    fn eth(r: &OptionRisk) -> &Underlying {
        r.underlyings.iter().find(|u| u.factor == "ETH").unwrap()
    }

    fn near(got: f64, want: f64, within: f64) {
        assert!(
            (got - want).abs() <= within,
            "got {got}, want {want} within {within}"
        );
    }

    /// The spec's hedged short straddle: −10 calls and −10 puts at 2,000,
    /// 7 days, IV 0.6, +5 ETH of perpetual, mark and forward 2,000, D = 1.
    fn straddle() -> Book {
        let mut b = Book::new();
        for (name, call, delta) in [
            ("ETH-20261206-2000-C", true, 0.53),
            ("ETH-20261206-2000-P", false, -0.47),
        ] {
            b.captured(
                option(name, -10.0, [delta, 0.0024, 1.1, -3.9]),
                reference(2000.0, call, 7),
                0.6,
                2000.0,
                1.0,
            );
        }
        b.holdings.push(perp("ETH-PERP", 5.0));
        b
    }

    #[test]
    fn short_options_on_eth_state_their_greeks_in_usd() {
        let mut b = Book::new();
        b.holdings.push(option(
            "ETH-20261225-2000-P",
            1.0,
            [-0.8, -0.02, -60.0, 85.0],
        ));
        let r = b.measure();
        let g = eth(&r).greeks;
        assert_eq!(g.delta, Some(-1600.0));
        assert_eq!(g.gamma_1pct, Some(-800.0));
        assert_eq!(g.vega_point, Some(-60.0));
        assert_eq!(g.theta_day, Some(85.0));
        assert_eq!(r.totals, g);
    }

    #[test]
    fn greeks_are_stated_without_a_ladder() {
        let mut b = Book::new();
        b.holdings.push(option(
            "ETH-20261225-2000-P",
            1.0,
            [-0.8, -0.02, -60.0, 85.0],
        ));
        b.references
            .insert("ETH-20261225-2000-P".into(), reference(2000.0, false, 26));
        let r = b.measure();
        let u = eth(&r);
        assert_eq!(u.greeks.delta, Some(-1600.0));
        assert_eq!((u.ladder.as_ref(), u.expiries.as_ref()), (None, None));
        assert_eq!(u.unmeasured[0].why, "capture serves no pricing for it");
    }

    #[test]
    fn the_discount_is_implied_by_the_marks() {
        let mut b = Book::new();
        for (name, strike, call) in [
            ("ETH-20261225-1900-P", 1900.0, false),
            ("ETH-20261225-2100-C", 2100.0, true),
        ] {
            b.captured(
                option(name, -1.0, [0.3, 0.001, 2.0, -1.0]),
                reference(strike, call, 26),
                0.6,
                2000.0,
                0.9973,
            );
        }
        let r = b.measure();
        near(r.discounts[&(NOW + 26 * DAY)], 0.9973, 1e-12);
    }

    #[test]
    fn an_expiry_of_tiny_options_is_undiscounted() {
        let mut b = Book::new();
        b.captured(
            option("ETH-20261206-4000-C", -1.0, [0.0, 0.0, 0.0, 0.0]),
            reference(4000.0, true, 7),
            0.3,
            2000.0,
            0.99,
        );
        assert_eq!(b.measure().discounts[&(NOW + 7 * DAY)], 1.0);
    }

    #[test]
    fn a_hedged_short_straddle_across_spot() {
        let r = straddle().measure();
        let l = eth(&r).ladder.as_ref().expect("a ladder");
        assert_eq!(l.spot, vec![1800.0, 2000.0, 2200.0]);
        near(l.options_delta_usd[2], -16_839.0, 1.0);
        near(l.net_delta_usd[2], -5_839.0, 1.0);
        near(l.pnl_usd[2], 108.0, 1.0);
        near(l.options_delta_usd[0], 14_040.0, 1.0);
        near(l.net_delta_usd[0], 23_040.0, 1.0);
        near(l.pnl_usd[0], -1_828.0, 1.0);
    }

    #[test]
    fn the_ladder_at_zero_is_now() {
        let r = straddle().measure();
        let u = eth(&r);
        let l = u.ladder.as_ref().unwrap();
        assert_eq!(l.pnl_usd[1], 0.0);
        // The venue's delta $ is stated beside the revalued one.
        near(
            u.greeks.delta.unwrap(),
            -10.0 * (0.53 - 0.47) * 2000.0,
            1e-9,
        );
        near(l.options_delta_usd[1], -662.8, 1.0);
    }

    #[test]
    fn short_gamma_peaks_at_the_strike() {
        let r = straddle().measure();
        let g = &eth(&r).ladder.as_ref().unwrap().gamma_1pct_usd;
        near(g[0], -815.0, 1.0);
        near(g[1], -1_919.0, 1.0);
        near(g[2], -1_042.0, 1.0);
    }

    #[test]
    fn two_expiries_held_list_nearest_first() {
        let mut b = Book::new();
        b.captured(
            option("ETH-20261225-2000-P", -2.0, [-0.4, 0.001, 2.0, -1.0]),
            reference(2000.0, false, 26),
            0.6,
            2000.0,
            1.0,
        );
        b.captured(
            option("ETH-20261204-2000-C", -1.0, [0.5, 0.002, 1.0, -2.0]),
            reference(2000.0, true, 5),
            0.6,
            2000.0,
            1.0,
        );
        let r = b.measure();
        let e = eth(&r).expiries.as_ref().unwrap();
        assert_eq!(e.len(), 2, "no third expiry");
        assert_eq!(e[0].expiry_micros, NOW + 5 * DAY);
        assert_eq!(e[0].left_seconds, 5 * 86_400);
        assert_eq!(e[0].contracts, -1.0);
        assert_eq!(e[0].greeks.delta, Some(-0.5 * 2000.0));
        assert_eq!(e[1].expiry_micros, NOW + 26 * DAY);
    }

    #[test]
    fn pricing_three_minutes_old_unmeasures_the_ladder() {
        let mut b = straddle();
        b.quotes.get_mut("ETH-20261206-2000-C").unwrap().at_micros = NOW - 180_000_000;
        let r = b.measure();
        let u = eth(&r);
        assert_eq!((u.ladder.as_ref(), u.expiries.as_ref()), (None, None));
        assert_eq!(u.unmeasured[0].what, "derive-xyz/sub1 ETH-20261206-2000-C");
        assert_eq!(u.unmeasured[0].why, "its pricing is 3 min old");
    }

    #[test]
    fn one_option_not_yet_captured_spares_the_other_underlying() {
        let mut b = straddle();
        b.captured(
            Holding {
                underlying: Some("BTC".into()),
                ..option("BTC-20261225-60000-P", -1.0, [-0.4, 0.00004, 90.0, -40.0])
            },
            reference(60_000.0, false, 26),
            0.5,
            60_200.0,
            1.0,
        );
        b.holdings
            .push(option("ETH-20261225-2400-C", -1.0, [0.2, 0.001, 2.0, -1.0]));
        b.references
            .insert("ETH-20261225-2400-C".into(), reference(2400.0, true, 26));
        let r = b.measure();
        let btc = r.underlyings.iter().find(|u| u.factor == "BTC").unwrap();
        assert!(btc.ladder.is_some() && btc.expiries.is_some());
        let u = eth(&r);
        assert!(u.ladder.is_none());
        assert_eq!(u.unmeasured.len(), 1);
        assert_eq!(u.unmeasured[0].what, "derive-xyz/sub1 ETH-20261225-2400-C");
        assert!(u.greeks.delta.is_some());
    }

    #[test]
    fn a_refused_option_is_named_with_the_crates_reason() {
        let mut b = straddle();
        b.quotes.get_mut("ETH-20261206-2000-P").unwrap().iv = -0.1;
        let r = b.measure();
        let u = eth(&r);
        assert!(u.ladder.is_none());
        assert_eq!(u.unmeasured[0].what, "derive-xyz/sub1 ETH-20261206-2000-P");
        assert_eq!(u.unmeasured[0].why, "vol=-0.1 must be zero or more");
    }

    #[test]
    fn an_option_past_expiry_awaits_settlement() {
        let mut b = straddle();
        let gone = "ETH-20261129-1800-P";
        b.holdings.push(option(gone, 3.0, [-1.0, 0.0, 0.0, 0.0]));
        b.references.insert(
            gone.into(),
            Reference {
                strike: 1800.0,
                call: false,
                expiry_micros: NOW - 600_000_000,
            },
        );
        let r = b.measure();
        assert_eq!(
            r.awaiting_settlement,
            vec![Settling {
                name: format!("derive-xyz/sub1 {gone}"),
                amount: 3.0
            }]
        );
        let u = eth(&r);
        assert!(u.ladder.is_some(), "{:?}", u.unmeasured);
        let l = u.ladder.as_ref().unwrap();
        near(l.net_delta_usd[2], -5_839.0, 1.0);
        // The venue's delta $ beside the ladder is of the live options only:
        // the settling put's −1 is in the USD greeks, not in the comparison.
        near(
            l.venue_delta_usd.unwrap(),
            -10.0 * (0.53 - 0.47) * 2000.0,
            1e-9,
        );
        near(
            u.greeks.delta.unwrap(),
            -10.0 * (0.53 - 0.47) * 2000.0 - 3.0 * 2000.0,
            1e-9,
        );
    }
}
