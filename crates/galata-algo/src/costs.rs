//! **What an order and a position cost** (`add-algo-market-helpers`): the fee
//! of an order, the least distance that pays for an entry and its exit, and
//! the funding a position pays or receives next.
//!
//! Each is a function of what it is handed, in decimals, so it answers the
//! same in a live run, a test and a replay. An algo reads its instruments'
//! rule and funding from its context ([`crate::Ctx::fees`],
//! [`crate::Ctx::funding`]) and hands them here.
//!
//! **A rule is the venue's base tier, not the account's own** (see
//! [`galata_wire::costs`]): every fee says which rule it came from. Where
//! there is no rule, or no funding has been stated, there is nothing to hand
//! these functions, and so no figure: an unknown is never answered as zero.

use galata_wire::Num;
pub use galata_wire::costs::{BASE, Fees, FundingRule, Paid};
use rust_decimal::RoundingStrategy;

/// **An instrument's fee rule, and which rule it is.**
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FeeRule {
    /// The rates, any fixed charge and any cap.
    pub fees: Fees,
    /// Which rule: [`BASE`], the venue's base tier.
    pub name: &'static str,
}

impl FeeRule {
    /// A venue's base rule; `None` for a venue with no rule stated.
    pub fn base(venue: &str) -> Option<FeeRule> {
        galata_wire::costs::schedule()
            .get(venue)
            .map(|fees| FeeRule {
                fees: *fees,
                name: BASE,
            })
    }
}

/// **A fee, and the rule it was computed from.**
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fee {
    /// The fee, in USDC.
    pub usdc: Num,
    /// The rule's name: [`BASE`] is not the account's own tier.
    pub rule: &'static str,
}

/// **The fee of an order** of `size` at `price`, resting (`makes`) or taking.
/// `index` is an option's underlying index, where it is an option: a rule
/// that charges an option on its underlying's notional, capped by a share of
/// its premium, needs it.
///
/// This is the paper venue's own arithmetic: a paper fill of the same price,
/// size and making or taking is charged this figure.
pub fn fee(rule: &FeeRule, price: Num, size: Num, makes: bool, index: Option<Num>) -> Fee {
    Fee {
        usdc: rule.fees.charge(size, price, makes, index),
        rule: rule.name,
    }
}

/// **The least distance between an entry and its exit that pays both fees**,
/// as a fraction of the entry price, for a perpetual or spot position worth
/// `notional` at its entry: an exit that far in the position's favour gains
/// no less than the two fees cost. Rounded up to ten places, so that the
/// answer always covers them.
///
/// It is the same for a long and a short, and is the long's figure, the
/// greater of the two. `None` for a notional that is not positive. An
/// option's fee does not scale with its price, so its cost is each leg's
/// [`fee`].
pub fn round_trip(
    rule: &FeeRule,
    notional: Num,
    entry_makes: bool,
    exit_makes: bool,
) -> Option<Num> {
    if notional <= Num::ZERO {
        return None;
    }
    let rate = |makes: bool| {
        if makes {
            rule.fees.maker
        } else {
            rule.fees.taker
        }
    };
    let fixed = |makes: bool| {
        if makes {
            Num::ZERO
        } else {
            rule.fees.taker_base
        }
    };
    // A long of q at p, sold at p(1 + d): it gains q p d and pays
    // q p m_e + q p (1 + d) m_x + the fixed charges. Solved for d.
    let left = Num::ONE - rate(exit_makes);
    if left <= Num::ZERO {
        return None;
    }
    let d = (rate(entry_makes)
        + rate(exit_makes)
        + (fixed(entry_makes) + fixed(exit_makes)) / notional)
        / left;
    Some(
        d.round_dp_with_strategy(10, RoundingStrategy::AwayFromZero)
            .normalize(),
    )
}

/// **A perpetual's funding as its venue last stated it.**
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Funding {
    /// The rate, for one interval.
    pub rate: Num,
    /// The interval the rate is for, in micros.
    pub interval_micros: i64,
    /// When it is next paid: as the venue stated it, else the end of the
    /// interval now running. `None` where the venue pays continuously and
    /// states no payment time.
    pub next_micros: Option<i64>,
    /// When the venue stated this rate, or else when it was received.
    pub stated_micros: i64,
}

/// **What a position pays or receives at the next payment**, in USDC, signed
/// as the venue signs a funding payment: a long pays a positive rate, so the
/// answer is negative. Where the venue pays continuously, it is the amount
/// for one interval of the rate.
pub fn funding_to_next(funding: &Funding, position: Num, mark: Num) -> Num {
    galata_wire::costs::money(-(position * mark * funding.rate))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn n(v: &str) -> Num {
        Num::from_str(v).unwrap()
    }

    fn rule(venue: &str) -> FeeRule {
        FeeRule::base(venue).unwrap()
    }

    fn rates(taker: &str, maker: &str) -> FeeRule {
        FeeRule {
            fees: Fees::rates(n(taker), n(maker)),
            name: BASE,
        }
    }

    #[test]
    fn a_resting_order_pays_the_maker_rate() {
        // 0.01% of 10,000.
        let f = fee(&rates("0.0005", "0.0001"), n("10000"), n("1"), true, None);
        assert_eq!(f.usdc, n("1"));
    }

    #[test]
    fn a_taking_order_pays_the_fixed_charge_too() {
        // Derive: 0.03% of 10,000 plus 0.50.
        let f = fee(&rule("derive-xyz"), n("10000"), n("1"), false, None);
        assert_eq!(f.usdc, n("3.5"));
        // A resting one pays no fixed charge.
        let f = fee(&rule("derive-xyz"), n("10000"), n("1"), true, None);
        assert_eq!(f.usdc, n("1"));
    }

    #[test]
    fn an_options_fee_is_capped_by_its_premium() {
        // On an index of 90,000 the rate's fee is 27.5; 12.5% of a premium of
        // 100 is 12.5, and that is the fee.
        let f = fee(
            &rule("derive-xyz"),
            n("100"),
            n("1"),
            false,
            Some(n("90000")),
        );
        assert_eq!(f.usdc, n("12.5"));
        // A dear premium: the rate's fee stands.
        let f = fee(
            &rule("derive-xyz"),
            n("1000"),
            n("1"),
            false,
            Some(n("90000")),
        );
        assert_eq!(f.usdc, n("27.5"));
    }

    #[test]
    fn a_fee_names_the_rule_it_used() {
        let f = fee(&rule("hyperliquid"), n("10000"), n("1"), false, None);
        assert_eq!(f.rule, "base");
        assert_eq!(rule("hyperliquid").name, BASE);
    }

    #[test]
    fn a_fee_is_the_tables_own_charge() {
        // What the paper venue charges a fill is `Fees::charge` on the same
        // table: an estimate and its fill agree, for each venue with a rule.
        let table = galata_wire::costs::schedule();
        for (venue, fees) in &table {
            let rule = rule(venue);
            for (price, size, makes, index) in [
                (n("10000"), n("1"), false, None),
                (n("9000"), n("0.5"), true, None),
                (n("120"), n("2"), false, Some(n("90000"))),
                (n("1200"), n("2"), true, Some(n("90000"))),
            ] {
                assert_eq!(
                    fee(&rule, price, size, makes, index).usdc,
                    fees.charge(size, price, makes, index),
                    "{venue}"
                );
            }
        }
    }

    #[test]
    fn a_venue_with_no_rule_has_none_and_one_that_charges_nothing_is_zero() {
        // No rule: nothing to compute a fee from, and no zero in its place.
        assert_eq!(FeeRule::base("elsewhere"), None);
        // A rule that charges nothing is a rule, and its fee is zero.
        let f = fee(&rule("rh-crypto"), n("3000"), n("1"), false, None);
        assert_eq!((f.usdc, f.rule), (Num::ZERO, "base"));
    }

    /// The fees of a round trip of `notional` at 100 with the exit `d` in
    /// its favour, and what it gains.
    fn trip(rule: &FeeRule, notional: Num, d: Num, long: bool, makes: (bool, bool)) -> (Num, Num) {
        let entry = n("100");
        let size = notional / entry;
        let exit = if long {
            entry * (Num::ONE + d)
        } else {
            entry * (Num::ONE - d)
        };
        let fees =
            fee(rule, entry, size, makes.0, None).usdc + fee(rule, exit, size, makes.1, None).usdc;
        (fees, size * entry * d)
    }

    #[test]
    fn making_both_ways_costs_twice_the_maker_rate() {
        let rule = rates("0.0005", "0.0001");
        let d = round_trip(&rule, n("10000"), true, true).unwrap();
        // 0.02% of the entry, and the hair more that the exit's own fee adds.
        assert!(d >= n("0.0002") && d < n("0.000201"), "{d}");
    }

    #[test]
    fn taking_the_exit_needs_more() {
        let rule = rates("0.0005", "0.0001");
        let both = round_trip(&rule, n("10000"), true, true).unwrap();
        let taken = round_trip(&rule, n("10000"), true, false).unwrap();
        assert!(taken > both, "{taken} > {both}");
    }

    #[test]
    fn a_round_trip_at_that_distance_pays_no_more_than_it_gains() {
        for venue in ["hyperliquid", "derive-xyz", "rh-crypto"] {
            let rule = rule(venue);
            for makes in [(true, true), (true, false), (false, true), (false, false)] {
                for notional in [n("50"), n("10000"), n("333.33")] {
                    let d = round_trip(&rule, notional, makes.0, makes.1).unwrap();
                    for long in [true, false] {
                        let (fees, gain) = trip(&rule, notional, d, long, makes);
                        assert!(
                            fees <= gain,
                            "{venue} {makes:?} {notional}: {fees} <= {gain}"
                        );
                    }
                    // A tenth less no longer pays for a long, where anything is charged.
                    let (fees, gain) = trip(&rule, notional, d * n("0.9"), true, makes);
                    assert!(d.is_zero() || fees > gain, "{venue}: the least distance");
                }
            }
        }
    }

    #[test]
    fn no_notional_has_no_distance() {
        assert_eq!(
            round_trip(&rule("hyperliquid"), Num::ZERO, true, true),
            None
        );
    }

    fn hourly(rate: &str) -> Funding {
        Funding {
            rate: n(rate),
            interval_micros: 3_600_000_000,
            next_micros: Some(3_600_000_000),
            stated_micros: 1,
        }
    }

    #[test]
    fn a_long_pays_a_positive_rate_and_a_short_receives_it() {
        let funding = hourly("0.0001");
        assert_eq!(funding_to_next(&funding, n("1"), n("90000")), n("-9"));
        assert_eq!(funding_to_next(&funding, n("-1"), n("90000")), n("9"));
        // A negative rate pays the long.
        assert_eq!(
            funding_to_next(&hourly("-0.0001"), n("1"), n("90000")),
            n("9")
        );
        assert_eq!(funding_to_next(&funding, Num::ZERO, n("90000")), Num::ZERO);
    }
}
