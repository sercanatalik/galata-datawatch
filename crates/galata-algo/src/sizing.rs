//! **Prices and sizes a venue will take** (`add-algo-order-tracking`): the
//! nearest valid price, a size on the step, a ladder of levels, and a local
//! check of an order against the limits in force.
//!
//! Every function here is pure and works in decimals from the instrument's
//! terms as the runner states them, so a live run, a test and a replay give
//! the same figures, digit for digit.

use galata_wire::{Num, Side};

use crate::algo::Limits;

/// **The best bid and the best ask**, as an algo last read them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Touch {
    /// The best bid.
    pub bid: Num,
    /// The best ask.
    pub ask: Num,
}

impl Touch {
    /// A touch.
    pub fn new(bid: Num, ask: Num) -> Touch {
        Touch { bid, ask }
    }

    /// The side an order on `side` rests among: the bid for a buy.
    pub fn own(&self, side: Side) -> Num {
        match side {
            Side::Bid => self.bid,
            Side::Ask => self.ask,
        }
    }

    /// The side an order on `side` trades against: the ask for a buy.
    pub fn opposite(&self, side: Side) -> Num {
        match side {
            Side::Bid => self.ask,
            Side::Ask => self.bid,
        }
    }
}

/// **The nearest valid price** at or below (`up` false) or at or above
/// `price`: on the instrument's tick grid and within its rule for significant
/// figures. `None` where there is none, a tick of zero included: never an
/// invalid price.
pub fn valid_price(terms: &galata_wire::Instrument, price: Num, up: bool) -> Option<Num> {
    if terms.tick_size <= Num::ZERO || price <= Num::ZERO {
        return None;
    }
    let mut step = terms.tick_size;
    for _ in 0..24 {
        let units = price / step;
        let rounded = if up { units.ceil() } else { units.floor() } * step;
        if terms.price_is_valid(rounded) {
            return Some(rounded.normalize());
        }
        step *= Num::TEN;
    }
    None
}

/// Why a size is no order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NoOrder {
    /// The terms state no size step.
    NoStep,
    /// Rounded down, it is below the instrument's minimum size, or nothing.
    BelowMinSize,
    /// At the price, it is worth less than the instrument's minimum notional.
    BelowMinNotional,
    /// The price has no valid value.
    NoPrice,
}

impl NoOrder {
    /// In words, for a log line.
    pub fn as_str(self) -> &'static str {
        match self {
            NoOrder::NoStep => "no size step",
            NoOrder::BelowMinSize => "below the minimum size",
            NoOrder::BelowMinNotional => "below the minimum notional",
            NoOrder::NoPrice => "no valid price",
        }
    }
}

/// `size` rounded **down** to the instrument's size step: never up.
pub fn floor_size(terms: &galata_wire::Instrument, size: Num) -> Num {
    if terms.lot_size <= Num::ZERO {
        return Num::ZERO;
    }
    ((size / terms.lot_size).floor() * terms.lot_size).normalize()
}

/// **A size the venue will take at `price`**: rounded down to the step, and
/// no order where that is below the minimum size or worth less than the
/// minimum notional.
pub fn order_size(terms: &galata_wire::Instrument, size: Num, price: Num) -> Result<Num, NoOrder> {
    if terms.lot_size <= Num::ZERO {
        return Err(NoOrder::NoStep);
    }
    let size = floor_size(terms, size);
    if size <= Num::ZERO || size < terms.min_size {
        return Err(NoOrder::BelowMinSize);
    }
    if terms.min_notional.is_some_and(|m| size * price < m) {
        return Err(NoOrder::BelowMinNotional);
    }
    Ok(size)
}

/// **How a ladder's prices are spaced from its reference**, each distance a
/// fraction of the reference.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Spacing {
    /// Each level this much further than the one before: 1%, 2%, 3%.
    Even(Num),
    /// The first gap, and each later gap the one before times the ratio.
    Growing {
        /// The first level's distance.
        first: Num,
        /// What each gap is of the one before.
        ratio: Num,
    },
    /// Each level's distance, as listed.
    Listed(Vec<Num>),
}

impl Spacing {
    /// The distance of level `index`, counted from 0; `None` past a list's
    /// end.
    fn distance(&self, index: usize) -> Option<Num> {
        match self {
            Spacing::Even(gap) => Some(*gap * Num::from(index as u64 + 1)),
            Spacing::Growing { first, ratio } => {
                let (mut gap, mut distance) = (*first, Num::ZERO);
                for _ in 0..=index {
                    distance += gap;
                    gap *= *ratio;
                }
                Some(distance)
            }
            Spacing::Listed(distances) => distances.get(index).copied(),
        }
    }
}

/// **How a ladder's levels share its total size.**
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Weights {
    /// Each the same.
    Even,
    /// Each the one before times the ratio.
    Growing(Num),
    /// As listed, one per level; a level past the list's end has no weight.
    Listed(Vec<Num>),
}

impl Weights {
    fn weight(&self, index: usize) -> Num {
        match self {
            Weights::Even => Num::ONE,
            Weights::Growing(ratio) => (0..index).fold(Num::ONE, |w, _| w * *ratio),
            Weights::Listed(weights) => weights.get(index).copied().unwrap_or(Num::ZERO),
        }
    }
}

/// One level of a ladder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    /// Which level, counted from 0 at the nearest to the reference.
    pub index: usize,
    /// Its price, valid, rounded away from the reference.
    pub price: Num,
    /// Its size, on the step.
    pub size: Num,
}

/// **A ladder**: the levels that can be orders, and the ones that cannot,
/// each named with why.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Ladder {
    /// The levels, nearest first.
    pub levels: Vec<Level>,
    /// Each level left out, by its index, and why.
    pub left_out: Vec<(usize, NoOrder)>,
}

/// **A ladder of `levels` on one side of `reference`**: buys below it, sells
/// above. A level whose price has no valid value or whose size is below the
/// instrument's minimum is left out and named; the others are as they would
/// have been.
pub fn ladder(
    terms: &galata_wire::Instrument,
    side: Side,
    reference: Num,
    levels: usize,
    spacing: &Spacing,
    total: Num,
    weights: &Weights,
) -> Ladder {
    let sum: Num = (0..levels).map(|i| weights.weight(i)).sum();
    let mut ladder = Ladder::default();
    for index in 0..levels {
        let price = spacing.distance(index).and_then(|distance| match side {
            Side::Bid => valid_price(terms, reference * (Num::ONE - distance), false),
            Side::Ask => valid_price(terms, reference * (Num::ONE + distance), true),
        });
        let Some(price) = price else {
            ladder.left_out.push((index, NoOrder::NoPrice));
            continue;
        };
        let share = if sum > Num::ZERO {
            total * weights.weight(index) / sum
        } else {
            Num::ZERO
        };
        match order_size(terms, share, price) {
            Ok(size) => ladder.levels.push(Level { index, price, size }),
            Err(why) => ladder.left_out.push((index, why)),
        }
    }
    ladder
}

/// Which limit holds an order back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Binds {
    /// The most one order may be worth.
    Order,
    /// The most the position in the instrument may be worth.
    Instrument,
    /// The most the positions together may be worth.
    Gross,
    /// The balance the algo stated.
    Balance,
}

/// **An intended order, and what the algo knows of its account**, for
/// [`fits`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Intended {
    /// Buy or sell.
    pub side: Side,
    /// Its size.
    pub size: Num,
    /// Its price, or the price it is judged at.
    pub price: Num,
    /// The position held in its instrument, signed.
    pub position: Num,
    /// What the algo's other positions are worth together, in US dollars.
    pub others_usd: Num,
    /// What the algo may spend on adding to a position, in US dollars, where
    /// it can read a balance to say so.
    pub available_usd: Option<Num>,
}

/// What [`fits`] answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fit {
    /// The largest size that is within every limit, on the step: the size
    /// asked where it fits, and zero where nothing does.
    pub size: Num,
    /// The limit that holds it back, where one does.
    pub binds: Option<Binds>,
}

impl Fit {
    /// Whether the size asked fits whole.
    pub fn fits(&self) -> bool {
        self.binds.is_none()
    }
}

/// **A local check of an order before it is sent**: whether it is within the
/// limits in force and the balance stated, and if not, the largest size that
/// is.
///
/// **Advisory.** galata-markets and, on a real account, galata-exec check
/// every order themselves and decide; an order this passes may still be
/// refused, and an algo that never calls this is treated no differently.
///
/// An order that only reduces the position is held back by the per-order
/// limit alone, as the limits themselves are.
pub fn fits(terms: &galata_wire::Instrument, order: &Intended, limits: Option<&Limits>) -> Fit {
    if order.price <= Num::ZERO {
        return Fit {
            size: Num::ZERO,
            binds: None,
        };
    }
    // The position, signed in the order's direction: negative where the
    // order reduces it.
    let along = match order.side {
        Side::Bid => order.position,
        Side::Ask => -order.position,
    };
    let reduced = (-along).max(Num::ZERO);
    let mut rooms: Vec<(Binds, Num)> = Vec::new();
    if let Some(limits) = limits {
        rooms.push((Binds::Order, limits.order_usd / order.price));
        rooms.push((
            Binds::Instrument,
            (limits.instrument_usd / order.price - along).max(reduced),
        ));
        rooms.push((
            Binds::Gross,
            ((limits.gross_usd - order.others_usd) / order.price - along).max(reduced),
        ));
    }
    if let Some(available) = order.available_usd {
        rooms.push((
            Binds::Balance,
            available.max(Num::ZERO) / order.price + reduced,
        ));
    }
    let mut fit = Fit {
        size: order.size,
        binds: None,
    };
    for (binds, room) in rooms {
        let room = floor_size(terms, room.max(Num::ZERO));
        if room < fit.size {
            fit = Fit {
                size: room,
                binds: Some(binds),
            };
        }
    }
    fit
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{n, terms};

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
