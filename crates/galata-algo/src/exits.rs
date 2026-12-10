//! **When a position is to be closed** (`add-algo-order-tracking`): a stop,
//! a take-profit, a trailing stop and a time limit.
//!
//! An exit rule only answers. It is handed the position and its average
//! entry as the account states them, the touch and the time, and says
//! whether to close and why; the algo acts by setting a
//! [`Target`](crate::target::Target) of zero. A rule sends nothing, so an
//! answer the algo does not act on places no order.

use galata_wire::Num;

use crate::sizing::Touch;
use crate::target::Held;

/// A trailing stop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Trail {
    /// The gain at which it is armed, as a fraction of the entry.
    pub arm: Num,
    /// How far back from the best price reached since it was armed the
    /// position is closed, as a fraction of that price.
    pub back: Num,
}

/// **An exit rule's distances**, each optional and each the algo's own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ExitSettings {
    /// Close at this loss, as a fraction of the entry.
    pub stop: Option<Num>,
    /// Close at this gain, as a fraction of the entry.
    pub take: Option<Num>,
    /// Close when the price falls back from its best.
    pub trail: Option<Trail>,
    /// Close a position held this long without being flat.
    pub hold_micros: Option<i64>,
    /// After a close, how long no new entry is to be made. 0 by default.
    pub wait_micros: i64,
}

/// Why to close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Exit {
    /// The stop.
    Stop,
    /// The take-profit.
    TakeProfit,
    /// The trailing stop.
    Trailing,
    /// The time limit.
    TimeLimit,
}

/// **One position's exit rule.**
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Exits {
    settings: ExitSettings,
    /// Long (1), short (-1) or flat (0), as last asked.
    sign: i8,
    /// Since when the position has been open.
    opened: Option<i64>,
    /// The best closing price since the trailing stop was armed.
    best: Option<Num>,
    /// Whether it has answered to close the position now held.
    closing: bool,
    wait_until: Option<i64>,
}

impl Exits {
    /// A rule.
    pub fn new(settings: ExitSettings) -> Exits {
        Exits {
            settings,
            ..Exits::default()
        }
    }

    /// Its settings, to change.
    pub fn settings_mut(&mut self) -> &mut ExitSettings {
        &mut self.settings
    }

    /// **Whether to close the position, and why.** A flat position is never
    /// closed. The stop and the take-profit are judged at the touch the
    /// position would close at: the bid for a long, the ask for a short.
    ///
    /// Asked with a flat position after it answered to close, it takes the
    /// close as ended and starts the wait before a new entry.
    pub fn ask(&mut self, held: Held, touch: Option<Touch>, now: i64) -> Option<Exit> {
        let sign = match held.size {
            size if size > Num::ZERO => 1,
            size if size < Num::ZERO => -1,
            _ => 0,
        };
        if sign == 0 {
            if self.closing {
                self.closed(now);
            }
            (self.sign, self.opened, self.best) = (0, None, None);
            return None;
        }
        if sign != self.sign {
            (self.sign, self.opened, self.best) = (sign, Some(now), None);
            self.closing = false;
        }
        let answer = self.judge(held, touch, now);
        self.closing |= answer.is_some();
        answer
    }

    fn judge(&mut self, held: Held, touch: Option<Touch>, now: i64) -> Option<Exit> {
        let long = self.sign > 0;
        let priced = held
            .entry
            .filter(|entry| *entry > Num::ZERO)
            .zip(touch.map(|t| if long { t.bid } else { t.ask }));
        if let Some((entry, close)) = priced {
            let gain = if long {
                (close - entry) / entry
            } else {
                (entry - close) / entry
            };
            // Judged by products, not by the gain: a quotient is rounded,
            // and a touch exactly at the distance must close.
            let (stop, take) = (self.settings.stop, self.settings.take);
            let stopped = stop.is_some_and(|stop| {
                if long {
                    close <= entry * (Num::ONE - stop)
                } else {
                    close >= entry * (Num::ONE + stop)
                }
            });
            if stopped {
                return Some(Exit::Stop);
            }
            let taken = take.is_some_and(|take| {
                if long {
                    close >= entry * (Num::ONE + take)
                } else {
                    close <= entry * (Num::ONE - take)
                }
            });
            if taken {
                return Some(Exit::TakeProfit);
            }
            if let Some(trail) = self.settings.trail {
                if self.best.is_none() && gain >= trail.arm {
                    self.best = Some(close);
                }
                if let Some(best) = self.best {
                    let best = if long {
                        best.max(close)
                    } else {
                        best.min(close)
                    };
                    self.best = Some(best);
                    let back = if long {
                        close <= best * (Num::ONE - trail.back)
                    } else {
                        close >= best * (Num::ONE + trail.back)
                    };
                    if back {
                        return Some(Exit::Trailing);
                    }
                }
            }
        }
        let held_for = self.opened.map(|at| now - at);
        if self
            .settings
            .hold_micros
            .zip(held_for)
            .is_some_and(|(limit, held)| held >= limit)
        {
            return Some(Exit::TimeLimit);
        }
        None
    }

    /// **Tell it its close has ended**, where the algo knows before the
    /// account states the position flat: the wait before a new entry starts
    /// now.
    pub fn closed(&mut self, now: i64) {
        self.closing = false;
        self.wait_until = Some(now + self.settings.wait_micros);
    }

    /// **Whether a new entry may be made**: no for the settings' wait after
    /// a close has ended, so that an algo does not reopen at once what it
    /// has just closed.
    pub fn may_enter(&self, now: i64) -> bool {
        self.wait_until.is_none_or(|until| now >= until)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{SEC, n};

    fn held(size: &str, entry: &str) -> Held {
        Held {
            size: n(size),
            entry: Some(n(entry)),
        }
    }

    fn touch(bid: &str, ask: &str) -> Option<Touch> {
        Some(Touch::new(n(bid), n(ask)))
    }

    #[test]
    fn a_touch_exactly_at_the_distance_closes() {
        // A distance whose quotient does not end: judged by products, the
        // touch exactly at it closes, and one tick inside does not.
        let third = n("1") / n("3") / n("100");
        let mut exits = Exits::new(ExitSettings {
            stop: Some(third),
            ..ExitSettings::default()
        });
        let at = n("300") * (Num::ONE - third);
        let inside = Some(Touch::new(at + n("0.0001"), n("301")));
        assert_eq!(exits.ask(held("2", "300"), inside, 0), None);
        let on = Some(Touch::new(at, n("301")));
        assert_eq!(exits.ask(held("2", "300"), on, 1), Some(Exit::Stop));
    }

    #[test]
    fn a_longs_stop() {
        let mut exits = Exits::new(ExitSettings {
            stop: Some(n("0.03")),
            ..ExitSettings::default()
        });
        // Not yet at 97.5; at 97, by the stop.
        assert_eq!(exits.ask(held("2", "100"), touch("97.5", "97.6"), 0), None);
        assert_eq!(
            exits.ask(held("2", "100"), touch("97", "97.1"), 1),
            Some(Exit::Stop)
        );
        // A short's is judged at the ask.
        let mut exits = Exits::new(ExitSettings {
            stop: Some(n("0.03")),
            ..ExitSettings::default()
        });
        assert_eq!(
            exits.ask(held("-2", "100"), touch("102.9", "102.99"), 0),
            None
        );
        assert_eq!(
            exits.ask(held("-2", "100"), touch("102.9", "103"), 1),
            Some(Exit::Stop)
        );
    }

    #[test]
    fn a_shorts_take_profit() {
        let mut exits = Exits::new(ExitSettings {
            take: Some(n("0.02")),
            ..ExitSettings::default()
        });
        assert_eq!(exits.ask(held("-1", "100"), touch("97.9", "98.1"), 0), None);
        assert_eq!(
            exits.ask(held("-1", "100"), touch("97.9", "98"), 1),
            Some(Exit::TakeProfit)
        );
        let mut exits = Exits::new(ExitSettings {
            take: Some(n("0.02")),
            ..ExitSettings::default()
        });
        assert_eq!(
            exits.ask(held("1", "100"), touch("102", "102.1"), 1),
            Some(Exit::TakeProfit)
        );
    }

    #[test]
    fn a_flat_position_and_a_rule_with_nothing_set_answer_no() {
        let mut exits = Exits::new(ExitSettings {
            stop: Some(n("0.03")),
            take: Some(n("0.02")),
            ..ExitSettings::default()
        });
        assert_eq!(exits.ask(Held::default(), touch("1", "2"), 0), None);
        let mut none = Exits::default();
        assert_eq!(none.ask(held("2", "100"), touch("1", "2"), 0), None);
        // With no entry or no touch, a price rule cannot be judged.
        let no_entry = Held {
            size: n("2"),
            entry: None,
        };
        assert_eq!(exits.ask(no_entry, touch("1", "2"), 0), None);
        assert_eq!(exits.ask(held("2", "100"), None, 0), None);
    }

    fn trailing() -> Exits {
        Exits::new(ExitSettings {
            trail: Some(Trail {
                arm: n("0.02"),
                back: n("0.01"),
            }),
            ..ExitSettings::default()
        })
    }

    #[test]
    fn a_trailing_stop_armed_then_fallen_back() {
        let mut exits = trailing();
        let long = held("1", "100");
        assert_eq!(exits.ask(long, touch("101", "101.1"), 0), None);
        assert_eq!(exits.ask(long, touch("104", "104.1"), 1), None);
        assert_eq!(exits.ask(long, touch("103", "103.1"), 2), None);
        assert_eq!(
            exits.ask(long, touch("102.9", "103"), 3),
            Some(Exit::Trailing)
        );
        // A short's follows the lowest ask.
        let mut exits = trailing();
        let short = held("-1", "100");
        assert_eq!(exits.ask(short, touch("95.9", "96"), 0), None);
        assert_eq!(exits.ask(short, touch("96.8", "96.9"), 1), None);
        assert_eq!(
            exits.ask(short, touch("96.9", "96.96"), 2),
            Some(Exit::Trailing)
        );
    }

    #[test]
    fn a_trailing_stop_never_armed_answers_no() {
        let mut exits = trailing();
        let long = held("1", "100");
        assert_eq!(exits.ask(long, touch("101.5", "101.6"), 0), None);
        assert_eq!(exits.ask(long, touch("99", "99.1"), 1), None);
    }

    #[test]
    fn a_position_held_past_the_time_limit() {
        let hour = 3_600 * SEC;
        let mut exits = Exits::new(ExitSettings {
            hold_micros: Some(hour),
            ..ExitSettings::default()
        });
        let long = held("1", "100");
        assert_eq!(exits.ask(long, None, 0), None);
        assert_eq!(exits.ask(long, None, hour - 1), None);
        assert_eq!(
            exits.ask(long, None, hour + 60 * SEC),
            Some(Exit::TimeLimit)
        );
        // Flat, then open again: the time starts again.
        assert_eq!(exits.ask(Held::default(), None, 2 * hour), None);
        assert_eq!(exits.ask(long, None, 2 * hour + 1), None);
        assert_eq!(exits.ask(long, None, 3 * hour), None);
        assert_eq!(exits.ask(long, None, 3 * hour + 1), Some(Exit::TimeLimit));
    }

    #[test]
    fn no_entry_for_the_wait_after_a_close() {
        let mut exits = Exits::new(ExitSettings {
            stop: Some(n("0.03")),
            wait_micros: 60 * SEC,
            ..ExitSettings::default()
        });
        assert!(exits.may_enter(0));
        assert_eq!(
            exits.ask(held("2", "100"), touch("97", "97.1"), 0),
            Some(Exit::Stop)
        );
        // The account states it flat: the close has ended.
        let ended = 5 * SEC;
        assert_eq!(exits.ask(Held::default(), touch("97", "97.1"), ended), None);
        assert!(!exits.may_enter(ended + 10 * SEC));
        assert!(exits.may_enter(ended + 61 * SEC));
        // A position that went flat without the rule's answer starts no wait.
        let mut exits = Exits::new(ExitSettings {
            stop: Some(n("0.03")),
            wait_micros: 60 * SEC,
            ..ExitSettings::default()
        });
        exits.ask(held("2", "100"), touch("100", "100.1"), 0);
        exits.ask(Held::default(), None, 1);
        assert!(exits.may_enter(2));
        // The algo may say so itself.
        exits.closed(10);
        assert!(!exits.may_enter(10 + 59 * SEC));
    }

    #[test]
    fn an_answer_sends_no_order() {
        // A rule holds no context to send through: it answers, and that is
        // all. Asked again, it answers the same and has still sent nothing.
        let mut exits = Exits::new(ExitSettings {
            stop: Some(n("0.03")),
            ..ExitSettings::default()
        });
        let mut rig = crate::testing::Rig::new();
        let (answer, sent) =
            rig.run(|ctx| exits.ask(held("2", "100"), touch("97", "97.1"), ctx.now_micros()));
        assert_eq!(answer, Some(Exit::Stop));
        assert!(sent.is_empty());
        assert_eq!(
            exits.ask(held("2", "100"), touch("97", "97.1"), 1),
            Some(Exit::Stop)
        );
    }
}
