//! Runner compatibility exports for the execution core.
pub use galata_exec_core::target::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::{Book, Instrument, Order, TimeInForce};
    use crate::algo::{Intent, Limits, Pricing, RecordLimits};
    use crate::sizing::{NoOrder, Touch};
    use crate::testing::{Rig, fill, instrument, n, placed, terms, update};
    use crate::tracked::{Heard, Refusal};
    use galata_wire::{Event, Kind, Num, Side};
    use std::collections::BTreeMap;

    struct Bench {
        rig: Rig,
        target: Target,
        touch: Option<Touch>,
    }

    impl Bench {
        fn new() -> Bench {
            Bench::with(TargetSettings::default())
        }

        fn with(settings: TargetSettings) -> Bench {
            Bench {
                rig: Rig::new(),
                target: Target::new(instrument(), settings),
                touch: Some(Touch::new(n("100"), n("100.5"))),
            }
        }

        fn limited(order_usd: &str) -> Bench {
            let mut bench = Bench::new();
            bench.rig.limits = Some(RecordLimits {
                defaults: Limits {
                    order_usd: n(order_usd),
                    instrument_usd: n("1000000"),
                    gross_usd: n("1000000"),
                },
                classes: BTreeMap::new(),
            });
            bench
        }

        fn step(&mut self, position: &str) -> (Moved, Vec<Intent>) {
            let (target, touch) = (&mut self.target, self.touch);
            self.rig.run(|ctx| target.step(ctx, n(position), touch))
        }

        fn id(&self) -> String {
            self.target.order().expect("an order").id().to_string()
        }

        /// Its order fills `size` and ends.
        fn fills(&mut self, side: &str, size: &str, status: &str) {
            let id = self.id();
            self.target
                .on_account(&fill(&id, side, "99.5", size), self.rig.now);
            self.target.on_account(&update(&id, status), self.rig.now);
        }
    }

    /// The one order among `sent`: side, size, limit, reduce-only.
    fn the_order(sent: &[Intent]) -> (Side, Num, Option<Num>, bool) {
        let orders = placed(sent);
        assert_eq!(orders.len(), 1, "{sent:?}");
        let order = orders[0];
        assert_eq!(order.time_in_force, TimeInForce::Ioc);
        let limit = match order.pricing {
            Pricing::Limit(price) => Some(price),
            Pricing::Market => None,
        };
        (order.side, order.size, limit, order.reduce_only)
    }

    #[test]
    fn the_next_order_is_told_without_being_sent() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        let (target, touch) = (&bench.target, bench.touch);
        let (next, sent) = bench.rig.run(|ctx| target.next(ctx, n("3"), touch));
        let order = next.expect("an order is due");
        assert_eq!(
            (order.side, order.size, order.reduce_only),
            (Side::Ask, n("3"), true)
        );
        assert!(sent.is_empty());
        assert!(bench.target.order().is_none());
        // The step sends the same order; while it is out, none is next.
        let (_, sent) = bench.step("3");
        assert_eq!(placed(&sent), [&order]);
        let (target, touch) = (&bench.target, bench.touch);
        let (next, _) = bench.rig.run(|ctx| target.next(ctx, n("3"), touch));
        assert_eq!(next, Err(Moved::InFlight));
    }

    #[test]
    fn a_rest_after_each_order_spaces_the_parts_of_a_move() {
        let mut bench = Bench::with(TargetSettings {
            rest_micros: 30_000_000,
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3").0, Moved::Sent);
        // Filled in part and ended: the account states 2 left, and the next
        // part still waits out the rest.
        bench.fills("ask", "1", "cancelled");
        bench.rig.after(29);
        assert_eq!(bench.step("2").0, Moved::Waiting);
        bench.rig.after(1);
        let (moved, sent) = bench.step("2");
        assert_eq!(moved, Moved::Sent);
        assert_eq!(the_order(&sent).1, n("2"));
    }

    #[test]
    fn a_market_order_is_sent_as_one() {
        let mut bench = Bench::with(TargetSettings {
            market: true,
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("3");
        let orders = placed(&sent);
        assert_eq!(orders[0].pricing, Pricing::Market);
        assert_eq!(
            orders[0].time_in_force,
            Order::market_sell("hyperliquid", "X", n("3")).time_in_force
        );
    }

    #[test]
    fn closing_a_long() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        let (moved, sent) = bench.step("3");
        assert_eq!(moved, Moved::Sent);
        // An immediate sell of 3, reduce-only, at a worst price 2% through
        // the bid.
        assert_eq!(the_order(&sent), (Side::Ask, n("3"), Some(n("98")), true));
    }

    #[test]
    fn hedging_toward_a_target() {
        let mut bench = Bench::new();
        bench.target.set(Some(n("0.1")));
        let (_, sent) = bench.step("0.64");
        // The difference of 0.54, rounded down to the step of 0.1.
        assert_eq!(the_order(&sent), (Side::Ask, n("0.5"), Some(n("98")), true));
        // Buying toward a larger position is not reducing.
        let mut bench = Bench::new();
        bench.target.set(Some(n("1")));
        let (_, sent) = bench.step("0.4");
        assert_eq!(
            the_order(&sent),
            (Side::Bid, n("0.6"), Some(n("102.6")), false)
        );
    }

    #[test]
    fn within_the_band_or_under_the_minimum_nothing_is_sent() {
        let mut bench = Bench::with(TargetSettings {
            band: n("0.5"),
            ..TargetSettings::default()
        });
        bench.target.set(Some(n("1")));
        assert_eq!(bench.step("0.6"), (Moved::AtTarget, vec![]));
        assert_eq!(bench.step("1"), (Moved::AtTarget, vec![]));
        assert_eq!(bench.step("0.5").0, Moved::Sent);
        // Under the instrument's minimum size.
        let mut bench = Bench::new();
        bench.target.set(Some(n("1")));
        assert_eq!(
            bench.step("0.95"),
            (Moved::NoOrder(NoOrder::BelowMinSize), vec![])
        );
        // With no target set, nothing.
        bench.target.set(None);
        assert_eq!(bench.step("3"), (Moved::Idle, vec![]));
    }

    #[test]
    fn one_order_in_flight_at_a_time() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3").0, Moved::Sent);
        assert_eq!(bench.step("3"), (Moved::InFlight, vec![]));
        bench.rig.after(10);
        assert_eq!(bench.step("3"), (Moved::InFlight, vec![]));
    }

    #[test]
    fn after_a_refusal_it_waits() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        let id = bench.id();
        assert_eq!(
            bench.target.on_refused(&id, bench.rig.now),
            Some(Refusal::Order)
        );
        bench.rig.after(5);
        assert_eq!(bench.step("3"), (Moved::Waiting, vec![]));
        bench.rig.after(25);
        assert_eq!(bench.step("3").0, Moved::Sent);
    }

    #[test]
    fn the_rest_follows_once_the_first_has_ended() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        bench.fills("ask", "2", "cancelled");
        // The account has not yet stated the position after it.
        assert_eq!(bench.step("3"), (Moved::AwaitingPosition, vec![]));
        let (moved, sent) = bench.step("1");
        assert_eq!(moved, Moved::Sent);
        assert_eq!(the_order(&sent), (Side::Ask, n("1"), Some(n("98")), true));
    }

    #[test]
    fn an_order_that_filled_nothing_is_not_sent_again_at_once() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        let id = bench.id();
        bench
            .target
            .on_account(&update(&id, "cancelled"), bench.rig.now);
        assert_eq!(bench.step("3"), (Moved::Waiting, vec![]));
        bench.rig.after(30);
        assert_eq!(bench.step("3").0, Moved::Sent);
    }

    #[test]
    fn a_sell_at_a_worst_price() {
        let mut bench = Bench::with(TargetSettings {
            worst: n("0.01"),
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("3");
        // A bid of 100, 1% through, on a tick of 0.1.
        assert_eq!(the_order(&sent).2, Some(n("99")));
        // A buy is priced through the ask, rounded up.
        let mut bench = Bench::with(TargetSettings {
            worst: n("0.01"),
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("-3");
        assert_eq!(
            the_order(&sent),
            (Side::Bid, n("3"), Some(n("101.6")), true)
        );
    }

    #[test]
    fn with_no_valid_price_nothing_is_sent_and_the_algo_is_told_why() {
        let mut bench = Bench::new();
        bench.rig = Rig::with(terms("0", "0.1", "0.1"));
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3"), (Moved::NoOrder(NoOrder::NoPrice), vec![]));
        // With no touch, there is nothing to price against.
        let mut bench = Bench::new();
        bench.touch = None;
        bench.target.set(Some(Num::ZERO));
        assert_eq!(bench.step("3"), (Moved::NoTouch, vec![]));
    }

    #[test]
    fn a_market_order_where_the_algo_asks_for_one() {
        let mut bench = Bench::with(TargetSettings {
            market: true,
            ..TargetSettings::default()
        });
        bench.target.set(Some(Num::ZERO));
        let (_, sent) = bench.step("3");
        assert_eq!(the_order(&sent), (Side::Ask, n("3"), None, true));
    }

    #[test]
    fn a_close_larger_than_one_order_may_be_goes_in_parts() {
        // 392 dollars an order, at a worst price of 98: 4 at a time.
        let mut bench = Bench::limited("392");
        bench.target.set(Some(Num::ZERO));
        let mut sizes = Vec::new();
        for position in ["10", "6", "2"] {
            let (moved, sent) = bench.step(position);
            assert_eq!(moved, Moved::Sent);
            let (side, size, _, reduce_only) = the_order(&sent);
            assert_eq!((side, reduce_only), (Side::Ask, true));
            // No second order while the first has not ended.
            assert_eq!(bench.step(position).0, Moved::InFlight);
            bench.fills("ask", &size.to_string(), "filled");
            sizes.push(size);
        }
        assert_eq!(sizes, [n("4"), n("4"), n("2")]);
        assert_eq!(bench.step("0"), (Moved::AtTarget, vec![]));
    }

    #[test]
    fn a_move_through_zero_goes_as_two_orders() {
        let mut bench = Bench::new();
        bench.target.set(Some(n("-1")));
        let (_, sent) = bench.step("2");
        assert_eq!(the_order(&sent), (Side::Ask, n("2"), Some(n("98")), true));
        bench.fills("ask", "2", "filled");
        let (_, sent) = bench.step("0");
        assert_eq!(the_order(&sent), (Side::Ask, n("1"), Some(n("98")), false));
    }

    #[test]
    fn the_position_is_the_accounts_and_never_a_sum_of_fills() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        // The order filled; its fill never reached the algo, only its end.
        let id = bench.id();
        bench
            .target
            .on_account(&update(&id, "filled"), bench.rig.now);
        bench.rig.after(30);
        // The account's next position set states it flat: nothing further.
        assert_eq!(bench.step("0"), (Moved::AtTarget, vec![]));
    }

    #[test]
    fn an_immediate_order_unheard_of_ends_and_the_rest_is_sent() {
        let mut bench = Bench::new();
        bench.target.set(Some(Num::ZERO));
        bench.step("3");
        let id = bench.id();
        // A real account: a fill of 1 named by the venue's id, and no end.
        bench
            .target
            .on_account(&crate::testing::named(&id, "55", "open"), bench.rig.now);
        bench
            .target
            .on_account(&fill("55", "ask", "99.5", "1"), bench.rig.now);
        bench.rig.after(29);
        assert_eq!(bench.step("2").0, Moved::InFlight);
        bench.rig.after(1);
        let (moved, sent) = bench.step("2");
        assert_eq!(moved, Moved::Sent);
        assert_eq!(the_order(&sent).1, n("2"));
        // A fill for the ended one, later, is counted on it.
        assert_eq!(
            bench
                .target
                .on_account(&fill("55", "ask", "99.5", "0.5"), bench.rig.now),
            Heard::LateFill
        );
        assert_eq!(bench.target.ended()[0].filled(), n("1.5"));
    }

    #[test]
    fn a_position_is_read_from_the_position_set() {
        let rows = |size: &str| {
            let position: galata_wire::Position = serde_json::from_value(serde_json::json!({
                "instrument_venue": "hyperliquid", "ticker": "X", "size": size,
                "entry_price": "100",
            }))
            .unwrap();
            vec![Event::Position(position)]
        };
        let mut book = Book::default();
        book.sets.insert(Kind::Positions, rows("-2.5"));
        let held = Held::in_book(&book, &instrument());
        assert_eq!((held.size, held.entry), (n("-2.5"), Some(n("100"))));
        // An instrument with no row is flat.
        let other = Instrument::new("hyperliquid", "Y");
        assert_eq!(Held::in_book(&book, &other), Held::default());
        // An event that is no position set states nothing.
        assert_eq!(Held::in_set(&update("a", "open"), &instrument()), None);
    }
}
