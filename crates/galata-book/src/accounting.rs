//! **How fills become positions, in exact decimals** (`position-accounting`;
//! moved from galata-markets' strategies and galata-paper's account by
//! `consolidate-valuation`).
//!
//! - [`apply`]: one signed fill on a position by average cost. Opening or
//!   adding averages the entry by size; closing realises
//!   (price − entry) × closed × the position's direction; a fill that turns
//!   the position around opens the remainder at the fill's price. A fill at no
//!   known price leaves what it opens at an unknown entry, and a close of an
//!   unknown entry realises an unknown. The entry is rounded to twelve places;
//!   the realised PnL is returned exact, for the caller to book.
//! - [`Ledger`]: a position with its realised PnL (rounded to twelve places as
//!   it is booked), fees and funding, and the count of closes that realised an
//!   unknown; [`Ledger::since`] is a period's difference.
//! - [`split_by_signed_share`]: a payment on several holders of one
//!   instrument, by each one's signed share of the net, the parts summing
//!   exactly.

use galata_wire::Num;

/// A figure as money: twelve places, trailing zeros dropped.
pub fn money(n: Num) -> Num {
    n.round_dp(12).normalize()
}

/// A position after one fill.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Applied {
    /// Signed size after the fill.
    pub size: Num,
    /// Its average entry; `None` while unknown. Zero when flat.
    pub entry: Option<Num>,
    /// The PnL realised by the fill, exact; `None` when it closed something
    /// whose entry, or whose price, is unknown. Zero when it closed nothing.
    pub realised: Option<Num>,
}

/// **One signed fill on a position** of `size` at `entry` (`None` unknown),
/// at `price` (`None` unknown).
pub fn apply(size: Num, entry: Option<Num>, fill: Num, price: Option<Num>) -> Applied {
    let before = size;
    if before.is_zero() || before.is_sign_positive() == fill.is_sign_positive() {
        let total = before + fill;
        let entry = match (entry, price) {
            _ if total.is_zero() => Some(Num::ZERO),
            // Adding to an unknown entry, or at an unknown price: unknown.
            (Some(e), Some(p)) if !before.is_zero() => {
                Some(money((e * before.abs() + p * fill.abs()) / total.abs()))
            }
            (_, Some(p)) if before.is_zero() => Some(money(p)),
            _ => None,
        };
        return Applied {
            size: total,
            entry,
            realised: Some(Num::ZERO),
        };
    }
    let closed = fill.abs().min(before.abs());
    let direction = if before.is_sign_positive() {
        Num::ONE
    } else {
        -Num::ONE
    };
    let realised = entry.zip(price).map(|(e, p)| (p - e) * closed * direction);
    let after = before + fill;
    let entry = if after.is_zero() {
        Some(Num::ZERO)
    } else if after.is_sign_positive() != before.is_sign_positive() {
        // Reversed through flat: the remainder opened at this price.
        price
    } else {
        entry
    };
    Applied {
        size: after,
        entry,
        realised,
    }
}

/// **A position with its realised PnL, fees and funding**, as a strategy's
/// drill-down keeps one per instrument.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Ledger {
    /// Signed.
    pub size: Num,
    /// The average entry of what is held; meaningless while `entry_unknown`.
    pub entry: Num,
    /// What is held has no known entry.
    pub entry_unknown: bool,
    /// Realised PnL by average cost, each fill's rounded to twelve places.
    pub realised: Num,
    /// How many closes realised an unknown PnL.
    pub unknown_closes: u32,
    /// Fees paid.
    pub fees: Num,
    /// Funding, received positive.
    pub funding: Num,
    /// How many fees or payments were not stated, and so are not in `fees`
    /// or `funding`.
    pub unknown_costs: u32,
}

impl Ledger {
    /// Apply a fill of signed `size` at `price`.
    pub fn fill(&mut self, size: Num, price: Num) {
        self.fill_at(size, Some(price));
    }

    /// Apply a fill of signed `size` at `price`, or at no known price.
    pub fn fill_at(&mut self, size: Num, price: Option<Num>) {
        let entry = (!self.entry_unknown).then_some(self.entry);
        let a = apply(self.size, entry, size, price);
        match a.realised {
            Some(r) => self.realised += money(r),
            None => self.unknown_closes += 1,
        }
        self.size = a.size;
        self.entry_unknown = a.entry.is_none();
        self.entry = a.entry.unwrap_or(Num::ZERO);
    }

    /// Whether every fee and payment since an earlier ledger was stated.
    pub fn costs_known_since(&self, earlier: Option<&Ledger>) -> bool {
        self.unknown_costs == earlier.map_or(0, |e| e.unknown_costs)
    }

    /// This ledger less an earlier one of the same position: the realised
    /// PnL (unknown when an unknown close happened between them), fees and
    /// funding over the period.
    pub fn since(&self, earlier: Option<&Ledger>) -> (Option<Num>, Num, Num) {
        let earlier = earlier.cloned().unwrap_or_default();
        let realised = (self.unknown_closes == earlier.unknown_closes)
            .then(|| money(self.realised - earlier.realised));
        (
            realised,
            money(self.fees - earlier.fees),
            money(self.funding - earlier.funding),
        )
    }
}

/// A payment split between holders.
#[derive(Debug, Clone, PartialEq)]
pub enum Split<K> {
    /// Each holder's part, in the holders' order; they sum to the payment.
    Parts(Vec<(K, Num)>),
    /// No net position: no holder's share can be stated.
    Unattributed,
}

/// **A payment split by signed share**: each holder's part is the payment
/// times its position over the net, rounded to twelve places, the remainder
/// to the holder with the largest absolute position, so the parts sum exactly.
pub fn split_by_signed_share<K: Clone>(holders: &[(K, Num)], payment: Num) -> Split<K> {
    let net: Num = holders.iter().map(|(_, size)| *size).sum();
    if net.is_zero() {
        return Split::Unattributed;
    }
    let mut parts: Vec<(K, Num, Num)> = holders
        .iter()
        .map(|(k, size)| (k.clone(), *size, money(payment * size / net)))
        .collect();
    let remainder = payment - parts.iter().map(|(_, _, p)| *p).sum::<Num>();
    if let Some(largest) = parts.iter_mut().max_by_key(|(_, size, _)| size.abs()) {
        largest.2 += remainder;
    }
    Split::Parts(parts.into_iter().map(|(k, _, p)| (k, p)).collect())
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

    use super::*;

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }

    #[test]
    fn a_partial_close_realises_by_average_cost() {
        let mut l = Ledger::default();
        l.fill(n("2"), n("90000"));
        l.fill(n("-1"), n("92000"));
        assert_eq!(
            (l.size, l.entry, l.realised),
            (n("1"), n("90000"), n("2000"))
        );
    }

    #[test]
    fn adding_averages_the_entry() {
        let a = apply(n("1"), Some(n("100")), n("1"), Some(n("200")));
        assert_eq!((a.size, a.entry), (n("2"), Some(n("150"))));
    }

    #[test]
    fn a_reversal_opens_the_remainder_at_the_fill_price() {
        let a = apply(n("-1"), Some(n("100")), n("2"), Some(n("90")));
        assert_eq!(
            (a.size, a.entry, a.realised),
            (n("1"), Some(n("90")), Some(n("10")))
        );
    }

    #[test]
    fn closing_part_of_an_unknown_entry_realises_an_unknown() {
        let mut l = Ledger::default();
        l.fill_at(n("2"), None);
        assert!(l.entry_unknown);
        let before = l.clone();
        l.fill(n("-1"), n("95000"));
        assert_eq!((l.size, l.unknown_closes), (n("1"), 1));
        assert!(l.entry_unknown, "what is left keeps its unknown entry");
        assert_eq!(l.since(None).0, None);
        assert_eq!(before.since(None).0, Some(Num::ZERO));
        // Closed out entirely, a new position has a known entry again.
        l.fill(n("-1"), n("95000"));
        l.fill(n("1"), n("97000"));
        assert!(!l.entry_unknown);
        assert_eq!(l.entry, n("97000"));
    }

    #[test]
    fn a_close_inside_the_period_is_realised_by_the_whole_average_cost() {
        let mut l = Ledger::default();
        l.fill(n("1"), n("80000"));
        let start = l.clone();
        l.fill(n("-1"), n("90000"));
        assert_eq!(l.since(Some(&start)).0, Some(n("10000")));
    }

    #[test]
    fn opposite_holders_split_by_signed_share() {
        let split = split_by_signed_share(
            &[("hyperliquid", n("2")), ("basis-carry", n("-1"))],
            n("-9"),
        );
        assert_eq!(
            split,
            Split::Parts(vec![("hyperliquid", n("-18")), ("basis-carry", n("9"))])
        );
        assert_eq!(
            split_by_signed_share(&[("a", n("1")), ("b", n("-1"))], n("5")),
            Split::Unattributed
        );
    }

    /// A small deterministic generator, so the property tests need no crate.
    struct Lcg(u64);

    impl Lcg {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) % below
        }
    }

    #[test]
    fn the_parts_always_sum_exactly_to_the_payment() {
        // Sizes and payments as the venues state them: a few decimals.
        let mut rng = Lcg(11);
        for _ in 0..500 {
            let holders: Vec<(u64, Num)> = (0..3)
                .map(|k| {
                    let size = Num::from(rng.next(1000) + 1) / Num::from(1000);
                    (k, if rng.next(3) == 0 { -size } else { size })
                })
                .collect();
            let payment =
                (Num::from(rng.next(10_000_000)) - Num::from(5_000_000)) / Num::from(1_000_000);
            if let Split::Parts(parts) = split_by_signed_share(&holders, payment) {
                assert_eq!(parts.iter().map(|(_, p)| *p).sum::<Num>(), payment);
            }
        }
    }

    #[test]
    fn strategies_positions_and_pnl_reconcile_with_the_accounts() {
        let mut rng = Lcg(7);
        for _ in 0..200 {
            let mut account = Ledger::default();
            let mut parts = [Ledger::default(), Ledger::default(), Ledger::default()];
            for _ in 0..12 {
                let size = Num::from(rng.next(9) + 1) / Num::from(4);
                let size = if rng.next(2) == 0 { size } else { -size };
                let price = Num::from(90_000 + rng.next(4_000));
                account.fill(size, price);
                parts[rng.next(3) as usize].fill(size, price);
            }
            let mark = Num::from(91_500);
            let net: Num = parts.iter().map(|p| p.size).sum();
            assert_eq!(net, account.size, "positions sum to the account's");
            let total: Num = parts
                .iter()
                .map(|p| p.realised + p.size * (mark - p.entry))
                .sum();
            let whole = account.realised + account.size * (mark - account.entry);
            assert!((total - whole).abs() < n("0.000001"), "{total} != {whole}");
        }
    }
}
