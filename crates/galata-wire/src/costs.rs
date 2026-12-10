//! **What trading and holding cost on each venue** (`add-algo-market-helpers`):
//! the fee rule a fill is charged by, and how a perpetual's funding is stated
//! and paid. One table, read by the paper venue, which charges it, and by the
//! algo runner, which lets an algo estimate with it, so the two agree.
//!
//! # Fees
//!
//! Each venue's **base** rule, read from the venue's own pages on the date
//! stated: no volume discount, no staking discount, no rebate. An account's
//! own tier can differ, and nothing on the bus states it; a figure computed
//! here says it came from [`BASE`].
//!
//! | venue | rule | source, read 2026-11-29 |
//! |---|---|---|
//! | hyperliquid | perpetuals 0.045% taker, 0.015% maker | <https://hyperliquid.gitbook.io/hyperliquid-docs/trading/fees>, tier 0 |
//! | derive-xyz | 0.03% taker plus $0.50 a taker fill, 0.01% maker; an option's rate on the underlying's notional, capped at 12.5% of its premium | <https://docs.derive.xyz/reference/fees>; <https://docs.derive.xyz/docs/institutional-trading-rewards-program> |
//! | rh-crypto | none charged: see below | <https://robinhood.com/us/en/support/articles/crypto-fee-tiers> |
//!
//! **Derive's pages disagree on the taker's base charge**: the API reference
//! states $0.50, the help centre $0.10 for perpetuals. The API reference is
//! taken, as the venue's own contract.
//!
//! **Robinhood Crypto's fee depends on the account's tier**, set by its own
//! 30-day volume on the API's v2 orders, and none of that is on the bus. Its
//! rule charges nothing and says so by a fee of zero: the spread, which a fill
//! at the touch already pays, is the cost modelled.
//!
//! # Funding
//!
//! | venue | the rate is for | paid |
//! |---|---|---|
//! | hyperliquid | one hour | on the hour |
//! | derive-xyz | one hour | continuously: the venue states no payment time |
//!
//! Both venues print an hourly rate (`design/measured.md`: Hyperliquid's
//! `funding` per market, Derive's `f`, "current hourly funding rate").

use std::collections::BTreeMap;

use crate::Num;

/// Hyperliquid, as a venue is named on the bus.
pub const HYPERLIQUID: &str = "hyperliquid";
/// Derive. See [`HYPERLIQUID`].
pub const DERIVE: &str = "derive-xyz";
/// Robinhood Crypto. See [`HYPERLIQUID`].
pub const RH_CRYPTO: &str = "rh-crypto";

/// The name of the rule [`schedule`] holds: each venue's base tier, which is
/// not an account's own.
pub const BASE: &str = "base";

/// One hour, in micros.
pub const HOUR_MICROS: i64 = 3_600_000_000;

/// **A derived figure made one the record can hold**: at most twelve decimal
/// places (a USDC amount has six), trailing zeros dropped. A division can give
/// twenty-eight places, and an account's projection refuses more than
/// eighteen rather than round money itself.
pub fn money(value: Num) -> Num {
    value.round_dp(12).normalize()
}

/// One venue's fee rule.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Fees {
    /// On a fill that took liquidity, as a fraction of notional.
    pub taker: Num,
    /// On a fill that rested, as a fraction of notional.
    pub maker: Num,
    /// A fixed charge, in USDC, on each fill that took liquidity.
    pub taker_base: Num,
    /// Whether an option's rate applies to its underlying's notional (the
    /// index times the contracts) rather than to its premium.
    pub option_on_index: bool,
    /// The most an option's fee may be, as a fraction of its premium.
    pub option_cap: Option<Num>,
}

impl Fees {
    /// A rule of two rates and nothing else.
    pub fn rates(taker: Num, maker: Num) -> Fees {
        Fees {
            taker,
            maker,
            taker_base: Num::ZERO,
            option_on_index: false,
            option_cap: None,
        }
    }

    /// The fee on one fill of `quantity` at `price`. `index` is an option's
    /// underlying index, where it is an option.
    pub fn charge(&self, quantity: Num, price: Num, maker: bool, index: Option<Num>) -> Num {
        let rate = if maker { self.maker } else { self.taker };
        let basis = match index {
            Some(index) if self.option_on_index => quantity * index,
            _ => quantity * price,
        };
        let base = if maker { Num::ZERO } else { self.taker_base };
        let fee = money(rate * basis + base);
        match (index, self.option_cap) {
            (Some(_), Some(cap)) => fee.min(cap * quantity * price),
            _ => fee,
        }
    }
}

/// **Each venue's base fee rule**, by venue: what the paper venue charges and
/// what an algo reads.
pub fn schedule() -> BTreeMap<String, Fees> {
    BTreeMap::from([
        (
            HYPERLIQUID.to_string(),
            Fees::rates(Num::new(45, 5), Num::new(15, 5)),
        ),
        (
            DERIVE.to_string(),
            Fees {
                taker: Num::new(3, 4),
                maker: Num::new(1, 4),
                taker_base: Num::new(5, 1),
                option_on_index: true,
                option_cap: Some(Num::new(125, 3)),
            },
        ),
        (RH_CRYPTO.to_string(), Fees::rates(Num::ZERO, Num::ZERO)),
    ])
}

/// How a venue pays a perpetual's funding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Paid {
    /// At the end of each interval, counted from the epoch: on the hour, for
    /// an interval of one hour.
    OnTheInterval,
    /// Continuously: the venue states no payment time.
    Continuously,
}

/// **How one venue states and pays funding.**
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FundingRule {
    /// The interval the venue's printed rate is for, in micros.
    pub interval_micros: i64,
    /// When it is paid.
    pub paid: Paid,
}

impl FundingRule {
    /// **When funding is next paid after `now_micros`**: the end of the
    /// interval containing it. `None` where the venue pays continuously.
    pub fn next_micros(&self, now_micros: i64) -> Option<i64> {
        match self.paid {
            Paid::Continuously => None,
            Paid::OnTheInterval if self.interval_micros <= 0 => None,
            Paid::OnTheInterval => Some(
                now_micros
                    .div_euclid(self.interval_micros)
                    .saturating_add(1)
                    .saturating_mul(self.interval_micros),
            ),
        }
    }
}

/// **A venue's funding rule**; `None` for a venue with none stated here.
pub fn funding_rule(venue: &str) -> Option<FundingRule> {
    match venue {
        HYPERLIQUID => Some(FundingRule {
            interval_micros: HOUR_MICROS,
            paid: Paid::OnTheInterval,
        }),
        DERIVE => Some(FundingRule {
            interval_micros: HOUR_MICROS,
            paid: Paid::Continuously,
        }),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn n(v: &str) -> Num {
        Num::from_str(v).unwrap()
    }

    #[test]
    fn a_taker_and_a_maker_fill_on_each_venue() {
        let s = schedule();
        let hl = s["hyperliquid"];
        assert_eq!(hl.charge(n("1"), n("10000"), false, None), n("4.5"));
        assert_eq!(hl.charge(n("1"), n("10000"), true, None), n("1.5"));
        let derive = s["derive-xyz"];
        // A perpetual: 0.03% of 10,000 plus 0.50; 0.01% as maker.
        assert_eq!(derive.charge(n("1"), n("10000"), false, None), n("3.5"));
        assert_eq!(derive.charge(n("1"), n("10000"), true, None), n("1"));
        // An option: on the index, capped at 12.5% of the premium.
        assert_eq!(
            derive.charge(n("1"), n("1000"), false, Some(n("90000"))),
            n("27.5")
        );
        assert_eq!(
            derive.charge(n("1"), n("100"), true, Some(n("90000"))),
            n("9")
        );
        let rh = s["rh-crypto"];
        assert_eq!(rh.charge(n("1"), n("3000"), false, None), Num::ZERO);
        assert_eq!(rh.charge(n("1"), n("3000"), true, None), Num::ZERO);
    }

    #[test]
    fn funding_paid_on_the_hour_is_next_due_at_the_end_of_this_hour() {
        let rule = funding_rule(HYPERLIQUID).unwrap();
        assert_eq!(rule.interval_micros, HOUR_MICROS);
        assert_eq!(rule.next_micros(5 * HOUR_MICROS + 1), Some(6 * HOUR_MICROS));
        // On the hour itself, the payment due is the next one.
        assert_eq!(rule.next_micros(5 * HOUR_MICROS), Some(6 * HOUR_MICROS));
    }

    #[test]
    fn a_venue_that_pays_continuously_states_no_payment_time() {
        let rule = funding_rule(DERIVE).unwrap();
        assert_eq!(rule.interval_micros, HOUR_MICROS);
        assert_eq!(rule.next_micros(5 * HOUR_MICROS + 1), None);
    }

    #[test]
    fn a_venue_with_no_perpetual_has_no_funding_rule() {
        assert_eq!(funding_rule(RH_CRYPTO), None);
        assert_eq!(funding_rule("elsewhere"), None);
    }
}
