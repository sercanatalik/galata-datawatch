//! Runner compatibility exports for the execution core.
pub use galata_exec_core::sizing::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::Limits;
    use crate::testing::{n, terms};
    use galata_wire::{Num, Side};

    #[test]
    fn a_price_is_rounded_to_the_tick_in_the_direction_asked() {
        let terms = terms("0.5", "0.01", "0.01");
        // Rounded down to the tick; rounded outward for a sell.
        assert_eq!(valid_price(&terms, n("100.74"), false), Some(n("100.5")));
        assert_eq!(valid_price(&terms, n("100.74"), true), Some(n("101")));
        // On the grid already: itself, either way.
        assert_eq!(valid_price(&terms, n("100.5"), true), Some(n("100.5")));
    }

    #[test]
    fn a_price_keeps_within_the_significant_figures() {
        let mut terms = terms("0.0001", "0.01", "0.01");
        terms.price_figures = Some(5);
        assert_eq!(valid_price(&terms, n("14.98765"), false), Some(n("14.987")));
        assert_eq!(valid_price(&terms, n("14.98765"), true), Some(n("14.988")));
    }

    #[test]
    fn no_tick_known_is_no_price() {
        let terms = terms("0", "0.01", "0.01");
        assert_eq!(valid_price(&terms, n("100"), false), None);
        assert_eq!(valid_price(&terms, n("100"), true), None);
        assert_eq!(
            valid_price(&self::terms("0.5", "1", "1"), n("0"), true),
            None
        );
    }

    #[test]
    fn a_size_is_rounded_down_and_never_up() {
        let terms = terms("0.5", "0.01", "0.01");
        assert_eq!(order_size(&terms, n("0.1279"), n("100")), Ok(n("0.12")));
        assert_eq!(floor_size(&terms, n("0.1299999")), n("0.12"));
    }

    #[test]
    fn a_size_below_a_minimum_is_no_order() {
        let mut terms = terms("0.5", "0.01", "0.1");
        assert_eq!(
            order_size(&terms, n("0.07"), n("100")),
            Err(NoOrder::BelowMinSize)
        );
        terms.min_notional = Some(n("10"));
        assert_eq!(
            order_size(&terms, n("0.2"), n("40")),
            Err(NoOrder::BelowMinNotional)
        );
        assert_eq!(order_size(&terms, n("0.25"), n("40")), Ok(n("0.25")));
        assert_eq!(
            order_size(&self::terms("0.5", "0", "0"), n("1"), n("1")),
            Err(NoOrder::NoStep)
        );
    }

    #[test]
    fn three_even_levels() {
        let terms = terms("0.5", "0.01", "0.01");
        let built = ladder(
            &terms,
            Side::Bid,
            n("100"),
            3,
            &Spacing::Even(n("0.01")),
            n("3"),
            &Weights::Even,
        );
        let levels: Vec<_> = built.levels.iter().map(|l| (l.price, l.size)).collect();
        assert_eq!(
            levels,
            [(n("99"), n("1")), (n("98"), n("1")), (n("97"), n("1"))]
        );
        assert!(built.left_out.is_empty());
        // Sells are above the reference, rounded away from it.
        let sells = ladder(
            &terms,
            Side::Ask,
            n("100.2"),
            2,
            &Spacing::Even(n("0.01")),
            n("2"),
            &Weights::Even,
        );
        let prices: Vec<_> = sells.levels.iter().map(|l| l.price).collect();
        assert_eq!(prices, [n("101.5"), n("102.5")]);
    }

    #[test]
    fn growing_sizes_and_spacings() {
        let terms = terms("0.5", "0.01", "0.01");
        let built = ladder(
            &terms,
            Side::Bid,
            n("100"),
            3,
            &Spacing::Growing {
                first: n("0.01"),
                ratio: n("2"),
            },
            n("7"),
            &Weights::Growing(n("2")),
        );
        let levels: Vec<_> = built.levels.iter().map(|l| (l.price, l.size)).collect();
        // Gaps of 1%, 2% and 4%; sizes of 1, 2 and 4.
        assert_eq!(
            levels,
            [(n("99"), n("1")), (n("97"), n("2")), (n("93"), n("4"))]
        );
    }

    #[test]
    fn listed_spacings_and_weights() {
        let terms = terms("0.5", "0.01", "0.01");
        let built = ladder(
            &terms,
            Side::Ask,
            n("100"),
            3,
            &Spacing::Listed(vec![n("0.005"), n("0.02")]),
            n("4"),
            &Weights::Listed(vec![n("1"), n("3"), n("0")]),
        );
        let levels: Vec<_> = built.levels.iter().map(|l| (l.price, l.size)).collect();
        assert_eq!(levels, [(n("100.5"), n("1")), (n("102"), n("3"))]);
        // The third has no distance listed.
        assert_eq!(built.left_out, [(2, NoOrder::NoPrice)]);
    }

    #[test]
    fn a_level_too_small_is_left_out_and_named() {
        let terms = terms("0.5", "0.1", "0.5");
        let weights = Weights::Listed(vec![n("1"), n("5"), n("5")]);
        let spacing = Spacing::Even(n("0.01"));
        let built = ladder(&terms, Side::Bid, n("100"), 3, &spacing, n("4.4"), &weights);
        // The first's share is 0.4, under the minimum of 0.5.
        assert_eq!(built.left_out, [(0, NoOrder::BelowMinSize)]);
        let levels: Vec<_> = built
            .levels
            .iter()
            .map(|l| (l.index, l.price, l.size))
            .collect();
        assert_eq!(levels, [(1, n("98"), n("2")), (2, n("97"), n("2"))]);
    }

    #[test]
    fn a_ladder_is_the_same_wherever_it_is_built() {
        let terms = terms("0.0001", "0.01", "0.01");
        let build = || {
            ladder(
                &terms,
                Side::Bid,
                n("14.98765"),
                5,
                &Spacing::Growing {
                    first: n("0.003"),
                    ratio: n("1.5"),
                },
                n("123.456"),
                &Weights::Growing(n("1.3")),
            )
        };
        assert_eq!(build(), build());
        assert_eq!(build().levels.len(), 5);
    }

    fn limits(order: &str, instrument: &str, gross: &str) -> Limits {
        Limits {
            order_usd: n(order),
            instrument_usd: n(instrument),
            gross_usd: n(gross),
        }
    }

    fn intended(side: Side, size: &str, position: &str) -> Intended {
        Intended {
            side,
            size: n(size),
            price: n("1"),
            position: n(position),
            others_usd: Num::ZERO,
            available_usd: None,
        }
    }

    #[test]
    fn an_order_within_the_limits_fits() {
        let terms = terms("0.5", "0.01", "0.01");
        let fit = fits(
            &terms,
            &intended(Side::Bid, "3", "2"),
            Some(&limits("5", "10", "100")),
        );
        assert_eq!((fit.size, fit.binds, fit.fits()), (n("3"), None, true));
        // With no limits and no balance stated, anything fits.
        assert!(fits(&terms, &intended(Side::Bid, "1000", "0"), None).fits());
    }

    #[test]
    fn an_order_is_cut_to_the_per_instrument_limit() {
        let terms = terms("0.5", "0.01", "0.01");
        let fit = fits(
            &terms,
            &intended(Side::Bid, "5", "8"),
            Some(&limits("100", "10", "100")),
        );
        assert_eq!((fit.size, fit.binds), (n("2"), Some(Binds::Instrument)));
    }

    #[test]
    fn a_reducing_order_fits_at_the_per_instrument_limit() {
        let terms = terms("0.5", "0.01", "0.01");
        let limits = limits("100", "10", "10");
        assert!(fits(&terms, &intended(Side::Ask, "4", "10"), Some(&limits)).fits());
        // And where the position is already past it.
        assert!(fits(&terms, &intended(Side::Ask, "12", "12"), Some(&limits)).fits());
        // Adding at the limit: nothing fits.
        let fit = fits(&terms, &intended(Side::Bid, "1", "10"), Some(&limits));
        assert_eq!((fit.size, fit.binds), (n("0"), Some(Binds::Instrument)));
    }

    #[test]
    fn the_per_order_limit_holds_a_reducing_order_too() {
        let terms = terms("0.5", "0.01", "0.01");
        let fit = fits(
            &terms,
            &intended(Side::Ask, "9", "10"),
            Some(&limits("4", "10", "100")),
        );
        assert_eq!((fit.size, fit.binds), (n("4"), Some(Binds::Order)));
    }

    #[test]
    fn gross_and_the_balance_hold_what_adds() {
        let terms = terms("0.5", "0.01", "0.01");
        let mut order = intended(Side::Bid, "5", "0");
        order.others_usd = n("97");
        let fit = fits(&terms, &order, Some(&limits("100", "100", "100")));
        assert_eq!((fit.size, fit.binds), (n("3"), Some(Binds::Gross)));
        // A balance of 1.5 buys 1.5, and a short of 2 may be bought back
        // beside it.
        let mut order = intended(Side::Bid, "5", "0");
        order.available_usd = Some(n("1.5"));
        let fit = fits(&terms, &order, None);
        assert_eq!((fit.size, fit.binds), (n("1.5"), Some(Binds::Balance)));
        let mut order = intended(Side::Bid, "5", "-2");
        order.available_usd = Some(n("1.5"));
        assert_eq!(fits(&terms, &order, None).size, n("3.5"));
    }
}
