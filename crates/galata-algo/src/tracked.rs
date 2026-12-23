//! Runner compatibility exports for the execution core.
pub use galata_exec_core::tracked::*;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::{Order, TimeInForce};
    use crate::sizing::Touch;
    use crate::testing::{Rig, cancelled, fill, instrument, n, named, resting, update};
    use galata_wire::{Event, Side};

    fn buy(rig: &mut Rig, size: &str, price: &str) -> Tracked {
        rig.run(|ctx| Tracked::place(ctx, Order::limit_buy("hyperliquid", "X", n(size), n(price))))
            .0
    }

    fn ioc(rig: &mut Rig, size: &str) -> Tracked {
        rig.run(|ctx| {
            let mut order = Order::limit_sell("hyperliquid", "X", n(size), n("99"));
            order.time_in_force = TimeInForce::Ioc;
            Tracked::place(ctx, order)
        })
        .0
    }

    fn step(rig: &mut Rig, order: &mut Tracked, touch: Option<(&str, &str)>) -> (Stepped, usize) {
        let touch = touch.map(|(bid, ask)| Touch::new(n(bid), n(ask)));
        let (stepped, sent) = rig.run(|ctx| order.step(ctx, &Settings::default(), touch));
        (stepped, cancelled(&sent).len())
    }

    #[test]
    fn its_check_follows_it_and_leaves_once_it_ends() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let sent_at = rig.now;
        let id = order.id().to_string();
        assert_eq!(
            order.check(),
            Some(Check {
                client_order_id: id.clone(),
                check: "not_acknowledged",
                since_micros: sent_at,
            })
        );
        order.on_account(&update(&id, "open"), rig.now);
        assert_eq!(order.check().unwrap().check, "resting");
        // A cancel sent and not confirmed: stuck, since the cancel.
        rig.now += 40_000_000;
        let cancel_at = rig.now;
        rig.run(|ctx| order.cancel(ctx));
        let stuck = order.check().unwrap();
        assert_eq!(
            (stuck.check, stuck.since_micros),
            ("cancel_unconfirmed", cancel_at)
        );
        // Ended: it leaves the report.
        order.on_account(&update(&id, "cancelled"), rig.now);
        assert_eq!(order.check(), None);
    }

    #[test]
    fn acknowledged_then_filled_in_part() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        assert_eq!(order.state(), State::Sent);
        let id = order.id().to_string();
        assert_eq!(
            order.on_account(&update(&id, "open"), rig.now),
            Heard::Update
        );
        assert_eq!(
            order.on_account(&fill(&id, "bid", "100", "1"), rig.now),
            Heard::Fill
        );
        assert_eq!(order.state(), State::Open);
        assert_eq!((order.filled(), order.cost()), (n("1"), n("100")));
        assert_eq!(order.average(), Some(n("100")));
    }

    #[test]
    fn matched_by_the_venues_id() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        // Before the venue's id is stated, a fill naming it is not its.
        assert_eq!(
            order.on_account(&fill("777", "bid", "100", "1"), rig.now),
            Heard::NotMine
        );
        order.on_account(&named(&id, "777", "open"), rig.now);
        assert_eq!(order.venue_id(), Some("777"));
        assert_eq!(
            order.on_account(&fill("777", "bid", "100", "1"), rig.now),
            Heard::Fill
        );
        assert_eq!(order.filled(), n("1"));
        // Another order's events are not its.
        assert_eq!(
            order.on_account(&fill("778", "bid", "100", "1"), rig.now),
            Heard::NotMine
        );
        assert_eq!(
            order.on_account(&update("other", "filled"), rig.now),
            Heard::NotMine
        );
    }

    #[test]
    fn an_order_found_at_a_start() {
        let found = resting("a1-x-7", "bid", "100", "5", "3");
        let order = Tracked::adopt(&found, instrument(), 5).unwrap();
        assert_eq!(order.state(), State::Open);
        assert!(order.acknowledged());
        assert_eq!((order.filled(), order.cost()), (n("2"), n("200")));
        assert_eq!((order.id(), order.venue_id()), ("a1-x-7", Some("v-a1-x-7")));
        // An order nobody's algo placed is not adopted.
        let mut foreign = found.clone();
        foreign.client_id = None;
        assert_eq!(Tracked::adopt(&foreign, instrument(), 5), None);
    }

    /// Each event as paper tells it and as a real account does: the venue's
    /// id the client's own, or another.
    fn both_accounts(check: impl Fn(&dyn Fn(&str) -> String)) {
        check(&|id: &str| id.to_string());
        check(&|_: &str| "9001".to_string());
    }

    #[test]
    fn an_immediate_order_is_told_by_its_fills_alone() {
        both_accounts(|venue_id| {
            let mut rig = Rig::new();
            let mut order = ioc(&mut rig, "2");
            let id = order.id().to_string();
            let venue = venue_id(&id);
            if venue != id {
                // A real account's runner states the venue's id, and no end.
                order.on_account(&named(&id, &venue, "open"), rig.now);
            }
            assert_eq!(
                order.on_account(&fill(&venue, "ask", "99.5", "1.5"), rig.now),
                Heard::Fill
            );
            assert!(order.is_live());
            assert_eq!(
                order.on_account(&fill(&venue, "ask", "99", "0.5"), rig.now),
                Heard::Ended(End::Filled)
            );
            assert_eq!(order.ended(), Some(End::Filled));
            assert_eq!(order.filled(), n("2"));
        });
    }

    #[test]
    fn an_immediate_order_never_told_as_ended_ends_at_the_stuck_time() {
        both_accounts(|venue_id| {
            let mut rig = Rig::new();
            let mut order = ioc(&mut rig, "2");
            let id = order.id().to_string();
            let venue = venue_id(&id);
            if venue != id {
                order.on_account(&named(&id, &venue, "open"), rig.now);
            }
            order.on_account(&fill(&venue, "ask", "99", "1"), rig.now);
            rig.after(29);
            assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
            rig.after(1);
            // Ended, and no cancel sent for an order that does not rest.
            assert_eq!(step(&mut rig, &mut order, None), (Stepped::Ended, 0));
            assert_eq!(order.ended(), Some(End::Unanswered));
            assert_eq!(order.filled(), n("1"));
        });
    }

    #[test]
    fn an_immediate_orders_time_may_run_from_when_it_was_sent() {
        let settings = Settings {
            immediate_from_send: true,
            ..Settings::default()
        };
        let mut rig = Rig::new();
        let mut order = ioc(&mut rig, "2");
        let id = order.id().to_string();
        // A fill in part 20 s on does not start the time again.
        rig.after(20);
        order.on_account(&fill(&id, "ask", "99", "1"), rig.now);
        rig.after(9);
        let (stepped, _) = rig.run(|ctx| order.step(ctx, &settings, None));
        assert_eq!(stepped, Stepped::Nothing);
        rig.after(1);
        let (stepped, _) = rig.run(|ctx| order.step(ctx, &settings, None));
        assert_eq!(stepped, Stepped::Ended);
        assert_eq!(order.filled(), n("1"));
    }

    #[test]
    fn an_update_stating_what_remains_does_not_change_the_order() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "2", "100");
        let id = order.id().to_string();
        // A real account's update states what remains as the size, and may
        // state another price: with no amendment out, neither is read.
        let mut stated = update(&id, "open");
        if let Event::OrderUpdate(o) = &mut stated.event {
            o.size = Some(n("1.5"));
            o.remaining = Some(n("1.5"));
            o.limit_price = Some(n("99"));
        }
        assert_eq!(order.on_account(&stated, rig.now), Heard::Update);
        assert_eq!(order.size(), n("2"));
        assert_eq!(order.price(), Some(n("100")));
    }

    #[test]
    fn an_immediate_order_ends_by_its_update() {
        let mut rig = Rig::new();
        let mut order = ioc(&mut rig, "2");
        let id = order.id().to_string();
        order.on_account(&fill(&id, "ask", "99", "1"), rig.now);
        assert_eq!(
            order.on_account(&update(&id, "cancelled"), rig.now),
            Heard::Ended(End::Cancelled)
        );
        assert_eq!(order.filled(), n("1"));
    }

    #[test]
    fn a_resting_order_waits_for_its_update() {
        both_accounts(|venue_id| {
            let mut rig = Rig::new();
            let mut order = buy(&mut rig, "2", "100");
            let id = order.id().to_string();
            let venue = venue_id(&id);
            order.on_account(&named(&id, &venue, "open"), rig.now);
            assert_eq!(
                order.on_account(&fill(&venue, "bid", "100", "2"), rig.now),
                Heard::Fill
            );
            assert_eq!(order.state(), State::Open);
            assert_eq!(
                order.on_account(&named(&id, &venue, "filled"), rig.now),
                Heard::Ended(End::Filled)
            );
        });
    }

    #[test]
    fn an_order_never_acknowledged_is_cancelled() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        rig.after(29);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
        rig.after(2);
        assert_eq!(
            step(&mut rig, &mut order, None),
            (Stepped::StuckCancel(Stuck::Unacknowledged), 1)
        );
        assert_eq!(order.state(), State::Cancelling);
    }

    #[test]
    fn an_order_acknowledged_in_time_is_left() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        rig.after(2);
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        rig.after(29);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
        assert_eq!(order.state(), State::Open);
    }

    #[test]
    fn an_unconfirmed_cancel_is_sent_again_then_given_up() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        let (sent, _) = rig.run(|ctx| order.cancel(ctx));
        assert!(sent);
        // A second and a third, each 31 seconds after the one before.
        for cancels in [2, 3] {
            rig.after(31);
            assert_eq!(step(&mut rig, &mut order, None), (Stepped::CancelResent, 1));
            assert_eq!(order.cancels(), cancels);
        }
        // The third unconfirmed: given up, and no fourth.
        rig.after(31);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::GaveUp, 0));
        assert_eq!(order.ended(), Some(End::GaveUp));
        assert_eq!(order.cancels(), 3);
        // The venue's word, when it comes, replaces the guess.
        order.on_account(&update(&id, "cancelled"), rig.now);
        assert_eq!(order.ended(), Some(End::Cancelled));
    }

    #[test]
    fn a_cancel_confirmed_is_not_sent_again() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        rig.run(|ctx| order.cancel(ctx));
        // A second cancel is not sent while one is out.
        assert!(!rig.run(|ctx| order.cancel(ctx)).0);
        assert_eq!(
            order.on_account(&update(&id, "cancelled"), rig.now),
            Heard::Ended(End::Cancelled)
        );
        rig.after(31);
        assert_eq!(step(&mut rig, &mut order, None), (Stepped::Nothing, 0));
    }

    #[test]
    fn an_order_crossed_for_the_stuck_time_is_cancelled() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        assert_eq!(
            step(&mut rig, &mut order, Some(("99.9", "100"))),
            (Stepped::Nothing, 0)
        );
        rig.after(31);
        assert_eq!(
            step(&mut rig, &mut order, Some(("99.8", "99.9"))),
            (Stepped::StuckCancel(Stuck::Crossed), 1)
        );
    }

    #[test]
    fn an_order_crossed_briefly_is_left() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        step(&mut rig, &mut order, Some(("99.9", "100")));
        rig.after(5);
        // The ask moves back above: the time crossed starts again.
        step(&mut rig, &mut order, Some(("100", "100.1")));
        rig.after(40);
        assert_eq!(
            step(&mut rig, &mut order, Some(("100", "100.1"))),
            (Stepped::Nothing, 0)
        );
        // Crossed again now: counted from now, not from before.
        assert_eq!(
            step(&mut rig, &mut order, Some(("99.9", "100"))),
            (Stepped::Nothing, 0)
        );
    }

    #[test]
    fn a_sell_is_crossed_by_the_bid() {
        let mut rig = Rig::new();
        let (mut order, _) = rig.run(|ctx| {
            Tracked::place(ctx, Order::limit_sell("hyperliquid", "X", n("1"), n("100")))
        });
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        step(&mut rig, &mut order, Some(("100", "100.1")));
        rig.after(30);
        assert_eq!(
            step(&mut rig, &mut order, Some(("100.2", "100.3"))),
            (Stepped::StuckCancel(Stuck::Crossed), 1)
        );
    }

    #[test]
    fn a_late_fill_is_counted_on_the_ended_order() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        order.on_account(&fill(&id, "bid", "100", "1"), rig.now);
        rig.run(|ctx| order.cancel(ctx));
        order.on_account(&update(&id, "cancelled"), rig.now);
        let mut kept = Kept::default();
        kept.keep(order);
        rig.after(2);
        assert_eq!(
            kept.on_account(&fill(&id, "bid", "100", "1"), rig.now),
            Heard::LateFill
        );
        assert_eq!(kept.orders()[0].filled(), n("2"));
        assert_eq!(kept.orders()[0].ended(), Some(End::Cancelled));
        // Kept for the settings' time, then forgotten.
        let settings = Settings::default();
        rig.after(590);
        kept.prune(&settings, rig.now);
        assert_eq!(kept.orders().len(), 1);
        rig.after(10);
        kept.prune(&settings, rig.now);
        assert!(kept.orders().is_empty());
    }

    #[test]
    fn a_fill_for_an_order_never_held_is_reported() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let stray = fill("nobody", "ask", "101.5", "0.7");
        let heard = order.on_account(&stray, rig.now);
        let unmatched = heard.unmatched(&stray).expect("no fill is dropped");
        assert_eq!(
            (
                unmatched.venue.as_deref(),
                unmatched.ticker.as_str(),
                unmatched.side,
                unmatched.size,
                unmatched.price
            ),
            (Some("hyperliquid"), "X", Side::Ask, n("0.7"), n("101.5"))
        );
        // A fill that was matched, and an event that is no fill, are not.
        let id = order.id().to_string();
        let own = fill(&id, "bid", "100", "1");
        assert_eq!(order.on_account(&own, rig.now).unmatched(&own), None);
        let other = update("nobody", "open");
        assert_eq!(order.on_account(&other, rig.now).unmatched(&other), None);
        // Several parts handed one event: matched if any took it.
        assert_eq!(Heard::NotMine.or(Heard::Fill), Heard::Fill);
        assert!(Heard::NotMine.or(Heard::NotMine).unmatched(&own).is_some());
    }

    #[test]
    fn a_refusal_ends_the_order_and_a_refused_cancel_leaves_it_to_the_venue() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        assert_eq!(order.on_refused("another", rig.now), None);
        assert_eq!(order.on_refused(&id, rig.now), Some(Refusal::Order));
        assert_eq!(order.ended(), Some(End::Refused));
        assert_eq!(order.on_refused(&id, rig.now), None);

        let mut order = buy(&mut rig, "3", "100");
        let id = order.id().to_string();
        order.on_account(&update(&id, "open"), rig.now);
        rig.run(|ctx| order.cancel(ctx));
        assert_eq!(order.on_refused(&id, rig.now), Some(Refusal::Cancel));
        assert_eq!(order.ended(), Some(End::Unknown));
        // It had filled after all: the venue's update says so.
        order.on_account(&update(&id, "filled"), rig.now);
        assert_eq!(order.ended(), Some(End::Filled));
    }

    #[test]
    fn an_amendment_reads_at_its_price_once_the_venue_states_it() {
        let mut rig = Rig::new();
        let mut order = buy(&mut rig, "3", "101");
        let id = order.id().to_string();
        // Not amended before it is open.
        assert!(!rig.run(|ctx| order.amend(ctx, n("102"))).0);
        order.on_account(&update(&id, "open"), rig.now);
        assert!(rig.run(|ctx| order.amend(ctx, n("102"))).0);
        assert_eq!(
            (order.price(), order.amending()),
            (Some(n("101")), Some(n("102")))
        );
        order.on_account(&crate::testing::priced(&id, "open", "102"), rig.now);
        assert_eq!((order.price(), order.amending()), (Some(n("102")), None));
        // A refused amendment leaves the order resting as it was.
        rig.run(|ctx| order.amend(ctx, n("103")));
        assert_eq!(order.on_refused(&id, rig.now), Some(Refusal::Amend));
        assert_eq!(
            (order.state(), order.price()),
            (State::Open, Some(n("102")))
        );
    }
}
