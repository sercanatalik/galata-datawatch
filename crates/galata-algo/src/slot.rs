//! Runner compatibility exports for the execution core.
pub use galata_exec_core::slot::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::Order;
    use crate::algo::{Intent, Pricing};
    use crate::sizing::Touch;
    use crate::testing::{Rig, cancelled, fill, instrument, n, placed, priced, resting, update};
    use crate::tracked::{End, Heard, Refusal, State, Stuck};
    use galata_wire::{Envelope, Num, Side};

    struct Bench {
        rig: Rig,
        slot: Slot,
        touch: Option<Touch>,
        position: Num,
    }

    impl Bench {
        fn new(side: Side, settings: SlotSettings) -> Bench {
            Bench {
                rig: Rig::new(),
                slot: Slot::new(instrument(), side, settings),
                touch: None,
                position: Num::ZERO,
            }
        }

        fn buying() -> Bench {
            Bench::new(Side::Bid, SlotSettings::default())
        }

        fn want(&mut self, price: &str, size: &str) {
            self.slot.want(Some(Want::at(n(price), n(size))));
        }

        fn touch(&mut self, bid: &str, ask: &str) {
            self.touch = Some(Touch::new(n(bid), n(ask)));
        }

        fn step(&mut self) -> (Did, Vec<Intent>) {
            let (slot, touch, position) = (&mut self.slot, self.touch, self.position);
            self.rig.run(|ctx| slot.step(ctx, touch, position))
        }

        fn id(&self) -> String {
            self.slot.order().expect("an order").id().to_string()
        }

        fn hear(&mut self, envelope: Envelope) -> Heard {
            self.slot.on_account(&envelope, self.rig.now)
        }

        /// Want, step, and have the venue acknowledge the order.
        fn rest(&mut self, price: &str, size: &str) -> String {
            self.want(price, size);
            assert_eq!(self.step().0, Did::Placed);
            let id = self.id();
            self.hear(update(&id, "open"));
            id
        }
    }

    fn limit(order: &Order) -> (Side, Num, Num) {
        match order.pricing {
            Pricing::Limit(price) => (order.side, order.size, price),
            Pricing::Market => panic!("a slot rests limits"),
        }
    }

    #[test]
    fn the_stuck_checks_alone_place_nothing() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        // Nothing held: the checks do nothing, and place nothing.
        let (slot, touch) = (&mut bench.slot, bench.touch);
        let (did, sent) = bench.rig.run(|ctx| slot.check(ctx, touch));
        assert_eq!((did, sent.len()), (Did::Nothing, 0));
        // An order never acknowledged is cancelled by them, once: the step
        // after, at the same instant, sends nothing more.
        assert_eq!(bench.step().0, Did::Placed);
        let id = bench.id();
        bench.rig.after(30);
        let (slot, touch) = (&mut bench.slot, bench.touch);
        let (did, sent) = bench.rig.run(|ctx| slot.check(ctx, touch));
        assert_eq!(did, Did::Cancelled(Why::Stuck(Stuck::Unacknowledged)));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        let (did, sent) = bench.step();
        assert_eq!((did, sent.len()), (Did::Nothing, 0));
        assert_eq!(bench.slot.stuck_cancels(), 1);
    }

    #[test]
    fn a_cancel_the_algo_asks_for_is_followed_by_no_wait() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        let slot = &mut bench.slot;
        let (sent_one, sent) = bench.rig.run(|ctx| slot.cancel(ctx));
        assert!(sent_one);
        assert_eq!(cancelled(&sent), [id.as_str()]);
        // A second is not sent while the first is out.
        let slot = &mut bench.slot;
        assert!(!bench.rig.run(|ctx| slot.cancel(ctx)).0);
        // Its end was asked for: the wanted order is placed again at once.
        bench.hear(update(&id, "cancelled"));
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn the_first_order() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        let orders = placed(&sent);
        assert_eq!(orders.len(), 1);
        assert_eq!(limit(orders[0]), (Side::Bid, n("2"), n("100")));
        assert!(!orders[0].reduce_only);
        // Stepped again, it holds the order and sends nothing.
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn the_want_moves_and_is_replaced_on_confirmation() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.want("101", "2");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::Moved));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        assert!(placed(&sent).is_empty());
        // Until the cancel is confirmed, nothing is placed.
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        assert_eq!(
            bench.hear(update(&id, "cancelled")),
            Heard::Ended(End::Cancelled)
        );
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        assert_eq!(limit(placed(&sent)[0]), (Side::Bid, n("2"), n("101")));
    }

    #[test]
    fn wanting_none_cancels_and_places_nothing_after() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.slot.want(None);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::NotWanted));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        bench.hear(update(&id, "cancelled"));
        bench.rig.after(120);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        assert!(bench.slot.order().is_none());
    }

    #[test]
    fn an_order_within_tolerance_stays() {
        let mut bench = Bench::new(
            Side::Bid,
            SlotSettings {
                price_tolerance: n("0.001"),
                size_tolerance: n("0.5"),
                ..SlotSettings::default()
            },
        );
        bench.rest("100.00", "2");
        bench.want("100.05", "2.4");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Past the price tolerance, it moves.
        bench.want("100.2", "2");
        assert_eq!(bench.step().0, Did::Cancelled(Why::Moved));
    }

    #[test]
    fn an_order_filled_in_part_is_not_cancelled_for_its_size() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "3");
        assert_eq!(bench.hear(fill(&id, "bid", "100", "1")), Heard::Fill);
        bench.want("100", "2");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Unfilled, a size that far off is replaced.
        let mut bench = Bench::buying();
        bench.rest("100", "3");
        bench.want("100", "2");
        assert_eq!(bench.step().0, Did::Cancelled(Why::Moved));
    }

    #[test]
    fn a_refusal_starts_the_wait() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        bench.step();
        let id = bench.id();
        assert_eq!(
            bench.slot.on_refused(&id, bench.rig.now),
            Some(Refusal::Order)
        );
        bench.rig.after(5);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // After the wait, the wanted order is placed.
        bench.rig.after(26);
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn an_end_it_did_not_ask_for_starts_the_wait() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.hear(update(&id, "cancelled"));
        bench.rig.after(29);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        bench.rig.after(1);
        assert_eq!(bench.step().0, Did::Placed);
        // A fill is an end the slot wants: no wait.
        let id = bench.id();
        bench.hear(update(&id, "filled"));
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn a_refused_cancel_empties_the_slot_without_a_wait() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.want("101", "2");
        bench.step();
        assert_eq!(
            bench.slot.on_refused(&id, bench.rig.now),
            Some(Refusal::Cancel)
        );
        assert!(bench.slot.order().is_none());
        assert_eq!(bench.step().0, Did::Placed);
        // What became of the old order is the venue's to say, and counted.
        assert_eq!(bench.hear(fill(&id, "bid", "100", "2")), Heard::LateFill);
        assert_eq!(bench.slot.ended()[0].filled(), n("2"));
    }

    #[test]
    fn refused_on_every_market_event_it_asks_at_most_twice_a_minute() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        let mut asked = 0;
        // Five market events a second, for a minute.
        for _ in 0..300 {
            if bench.step().0 == Did::Placed {
                asked += 1;
                let id = bench.id();
                bench.slot.on_refused(&id, bench.rig.now);
            }
            bench.rig.now += 200_000;
        }
        assert_eq!(asked, 2);
    }

    #[test]
    fn paused_it_asks_only_for_an_order_that_reduces() {
        // Long 2 and wanting a buy: nothing.
        let mut bench = Bench::buying();
        bench.rig.paused = true;
        bench.position = n("2");
        bench.want("100", "1");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Long 2 and wanting a sell of 1: placed.
        let mut bench = Bench::new(Side::Ask, SlotSettings::default());
        bench.rig.paused = true;
        bench.position = n("2");
        bench.want("101", "1");
        assert_eq!(bench.step().0, Did::Placed);
        // A sell of more than is held would open a short: nothing.
        let mut bench = Bench::new(Side::Ask, SlotSettings::default());
        bench.rig.paused = true;
        bench.position = n("2");
        bench.want("101", "3");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn paused_it_still_cancels() {
        let mut bench = Bench::buying();
        let id = bench.rest("100", "2");
        bench.rig.paused = true;
        bench.slot.want(None);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::NotWanted));
        assert_eq!(cancelled(&sent), [id.as_str()]);
    }

    fn following(every: i64) -> Bench {
        Bench::new(
            Side::Bid,
            SlotSettings {
                follow: Some(Follow {
                    distance: Num::ZERO,
                    every_micros: every * 1_000_000,
                }),
                ..SlotSettings::default()
            },
        )
    }

    fn amended(sent: &[Intent]) -> Vec<Num> {
        sent.iter()
            .filter_map(|i| match i {
                Intent::Amend { price, .. } => *price,
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_following_slot_is_repriced_once_an_interval() {
        let mut bench = following(60);
        bench.touch("100", "100.5");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        assert_eq!(limit(placed(&sent)[0]), (Side::Bid, n("1"), n("100")));
        let id = bench.id();
        bench.hear(update(&id, "open"));
        // The bid moves to 101, then to 102 ten seconds later: nothing yet.
        bench.rig.after(20);
        bench.touch("101", "101.5");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        bench.rig.after(10);
        bench.touch("102", "102.5");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // Sixty seconds after it was priced: one amendment, to the bid now.
        bench.rig.after(30);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Amended);
        assert_eq!(amended(&sent), [n("102")]);
        assert!(cancelled(&sent).is_empty() && placed(&sent).is_empty());
        // And no second one for the same price.
        bench.rig.after(120);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn an_amendment_not_yet_confirmed_reads_at_the_old_price() {
        let mut bench = following(60);
        bench.touch("101", "101.5");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        bench.step();
        let id = bench.id();
        bench.hear(update(&id, "open"));
        bench.rig.after(60);
        bench.touch("102", "102.5");
        assert_eq!(bench.step().0, Did::Amended);
        assert_eq!(bench.slot.order().unwrap().price(), Some(n("101")));
        bench.hear(priced(&id, "open", "102"));
        assert_eq!(bench.slot.order().unwrap().price(), Some(n("102")));
    }

    #[test]
    fn a_following_slot_rests_a_stated_distance_from_the_touch() {
        let mut bench = Bench::new(
            Side::Ask,
            SlotSettings {
                follow: Some(Follow {
                    distance: n("0.01"),
                    every_micros: 0,
                }),
                ..SlotSettings::default()
            },
        );
        bench.touch("99.5", "100");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        let (_, sent) = bench.step();
        assert_eq!(limit(placed(&sent)[0]), (Side::Ask, n("1"), n("101")));
        // With no touch, or no follow setting, such a want is not placed.
        let mut bench = following(60);
        bench.slot.want(Some(Want::at_touch(n("1"))));
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        let mut bench = Bench::buying();
        bench.touch("100", "100.5");
        bench.slot.want(Some(Want::at_touch(n("1"))));
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
    }

    #[test]
    fn a_slot_places_only_within_reach_of_the_touch() {
        let mut bench = Bench::new(
            Side::Bid,
            SlotSettings {
                reach: Some(n("0.02")),
                ..SlotSettings::default()
            },
        );
        // Wanting a buy 5% below the bid: nothing.
        bench.touch("100", "100.5");
        bench.want("95", "1");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // The bid falls until the want is 1.5% below it: placed.
        bench.touch("96.4", "96.9");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Placed);
        assert_eq!(limit(placed(&sent)[0]), (Side::Bid, n("1"), n("95")));
        // The bid rises away again: cancelled.
        let id = bench.id();
        bench.hear(update(&id, "open"));
        bench.touch("100", "100.5");
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::OutOfReach));
        assert_eq!(cancelled(&sent), [id.as_str()]);
    }

    #[test]
    fn a_stuck_order_is_cancelled_and_counted() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        bench.step();
        let id = bench.id();
        bench.rig.after(31);
        let (did, sent) = bench.step();
        assert_eq!(did, Did::Cancelled(Why::Stuck(Stuck::Unacknowledged)));
        assert_eq!(cancelled(&sent), [id.as_str()]);
        assert_eq!(bench.slot.stuck_cancels(), 1);
        // Unconfirmed: sent again twice, then given up.
        bench.rig.after(31);
        assert_eq!(bench.step().0, Did::CancelResent);
        bench.rig.after(31);
        assert_eq!(bench.step().0, Did::CancelResent);
        bench.rig.after(31);
        assert_eq!(bench.step(), (Did::GaveUp, vec![]));
        assert_eq!(bench.slot.stuck_cancels(), 2);
        // The algo cancels all and starts over; the slot waits.
        bench.slot.start_over(bench.rig.now);
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        bench.rig.after(30);
        assert_eq!(bench.step().0, Did::Placed);
    }

    #[test]
    fn nothing_is_sent_between_calls() {
        let mut bench = Bench::buying();
        bench.want("100", "2");
        bench.step();
        let sent = bench.rig.sent.len();
        // Stuck, and the algo handed nothing: no cancel until its next call.
        bench.rig.after(300);
        assert_eq!(bench.rig.sent.len(), sent);
        assert_eq!(
            bench.step().0,
            Did::Cancelled(Why::Stuck(Stuck::Unacknowledged))
        );
    }

    #[test]
    fn a_start_takes_the_order_it_finds() {
        let mut bench = Bench::buying();
        let found = resting("a1-old-3", "bid", "100", "5", "3");
        assert!(bench.slot.adopt(&found, bench.rig.now));
        assert_eq!(bench.slot.order().unwrap().filled(), n("2"));
        // The same want: it stays, and nothing is sent.
        bench.want("100", "5");
        assert_eq!(bench.step(), (Did::Nothing, vec![]));
        // An order on the other side is not its.
        let mut asks = Bench::new(Side::Ask, SlotSettings::default());
        assert!(!asks.slot.adopt(&found, asks.rig.now));
        // Nor a second one.
        assert!(!bench.slot.adopt(&found, bench.rig.now));
    }

    /// A small repeatable generator.
    struct Draws(u64);

    impl Draws {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % below
        }
    }

    /// Drive a slot with wants, steps and a venue that answers, for a seed;
    /// everything it sent. Checks at each step that the venue holds at most
    /// one of its orders.
    fn drive(seed: u64) -> Vec<Intent> {
        let mut bench = Bench::new(
            Side::Bid,
            SlotSettings {
                price_tolerance: n("0.001"),
                ..SlotSettings::default()
            },
        );
        let mut draws = Draws(seed);
        // The venue's truth: the orders placed and not ended.
        let mut out: Vec<String> = Vec::new();
        for _ in 0..600 {
            match draws.next(9) {
                0 => bench.slot.want(None),
                1 | 2 => {
                    let price = 100 + draws.next(4);
                    let size = 1 + draws.next(2);
                    bench.want(&price.to_string(), &size.to_string());
                }
                3 => {
                    // The venue acknowledges, or confirms a cancel.
                    if let Some(order) = bench.slot.order().cloned() {
                        let id = order.id().to_string();
                        if order.state() == State::Cancelling {
                            bench.hear(update(&id, "cancelled"));
                            out.retain(|o| *o != id);
                        } else {
                            bench.hear(update(&id, "open"));
                        }
                    }
                }
                4 => {
                    // A fill in part, or in full.
                    if let Some(id) = bench.slot.order().map(|o| o.id().to_string()) {
                        bench.hear(fill(&id, "bid", "100", "0.5"));
                        if draws.next(2) == 0 {
                            bench.hear(update(&id, "filled"));
                            out.retain(|o| *o != id);
                        }
                    }
                }
                5 => {
                    // The venue ends it unasked, or refuses it unacknowledged.
                    if let Some(order) = bench.slot.order().cloned() {
                        let id = order.id().to_string();
                        if order.state() == State::Sent {
                            bench.slot.on_refused(&id, bench.rig.now);
                        } else {
                            bench.hear(update(&id, "cancelled"));
                        }
                        out.retain(|o| *o != id);
                    }
                }
                6 => {
                    // Time passes, on a venue that answers: an order is
                    // acknowledged and a cancel confirmed before it does, so
                    // none is given up while the venue still holds it.
                    if let Some(order) = bench.slot.order().cloned() {
                        let id = order.id().to_string();
                        match order.state() {
                            State::Cancelling => {
                                bench.hear(update(&id, "cancelled"));
                                out.retain(|o| *o != id);
                            }
                            State::Sent => {
                                bench.hear(update(&id, "open"));
                            }
                            _ => {}
                        }
                    }
                    bench.rig.after(1 + draws.next(20) as i64);
                }
                _ => {
                    let (_, sent) = bench.step();
                    for intent in &sent {
                        if let Intent::Place {
                            client_order_id, ..
                        } = intent
                        {
                            out.push(client_order_id.clone());
                        }
                    }
                    assert!(out.len() <= 1, "two orders out: {out:?}");
                }
            }
        }
        bench.rig.sent
    }

    #[test]
    fn no_sequence_of_inputs_leaves_two_orders_out() {
        let mut placed_any = false;
        for seed in 0..200 {
            let sent = drive(seed);
            placed_any |= !placed(&sent).is_empty();
        }
        assert!(placed_any);
    }

    #[test]
    fn the_same_inputs_and_times_send_the_same_orders() {
        for seed in [3, 77, 1_234] {
            let (first, second) = (drive(seed), drive(seed));
            assert!(!first.is_empty());
            // The same orders, amendments and cancels, under the same ids.
            assert_eq!(first, second);
        }
    }

    #[test]
    fn restoring_a_pending_quote_does_not_resubmit() {
        let mut b = Bench::buying();
        b.want("100", "2");
        let (_, sent) = b.step();
        assert_eq!(sent.len(), 1);
        let bytes = serde_json::to_vec(&b.slot).unwrap();
        let restored: Slot = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(b.slot, restored);
        b.slot = restored;
        assert!(b.step().1.is_empty());
    }
}
