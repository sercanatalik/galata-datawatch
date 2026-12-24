//! **The example algo**: it watches its scope's quotes and places nothing. The runner runs it end to end in tests; a deployment needs
//! no algo of the owner's to have one to run. It declares one counter,
//! `quotes`, and adds to it on each quote, as an algo counts its own events;
//! and one param, `log_every`, the quotes between two lines of its log, as an
//! algo declares what it can be tuned by (`add-algo-params`).
//!
//! It also says what its instruments cost (`add-algo-market-helpers`): the
//! first quote of each instrument logs that instrument's fee rule, or that
//! its venue has none; and its funding is logged when first known and again
//! whenever its rate or its next payment time changes (a venue may restate
//! the same rate every second). A deployment can so check, reading only, that an
//! algo is handed its instruments' fees and funding.

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::{Envelope, Kind};

use galata_wire::params::{ParamSpec, Typed};

use crate::algo::{Algo, Book, Ctx, Declared, Scope};

/// The name the example is registered under.
pub const NAME: &str = "example";

/// The counter it declares.
pub const COUNTER: &str = "quotes";

/// The param it declares.
pub const PARAM: &str = "log_every";

/// Watches its scope's quotes, counting them, and places nothing.
#[derive(Debug, Default)]
pub struct Quiet {
    /// How many quotes it has seen.
    pub quotes: u64,
    /// The instruments whose fee rule it has logged, as `venue/ticker`.
    pub fees_told: BTreeSet<String>,
    /// For each instrument, the funding rate and next payment time it last
    /// logged.
    pub funding_told: BTreeMap<String, (galata_wire::Num, Option<i64>)>,
}

impl Quiet {
    /// Logs the instrument's fee rule on its first quote, and its funding
    /// when first known and whenever its rate or next payment time changes.
    fn tell_costs(&mut self, ctx: &Ctx, venue: &str, ticker: &str) {
        let key = format!("{venue}/{ticker}");
        if self.fees_told.insert(key.clone()) {
            match ctx.fees(venue, ticker) {
                Some(rule) => tracing::info!(
                    instrument = %key,
                    rule = rule.name,
                    maker = %rule.fees.maker,
                    taker = %rule.fees.taker,
                    taker_fixed = %rule.fees.taker_base,
                    "the example algo reads the instrument's fee rule"
                ),
                None => tracing::info!(
                    instrument = %key,
                    "the example algo reads no fee rule for the instrument"
                ),
            }
        }
        let Some(funding) = ctx.funding(venue, ticker) else {
            return;
        };
        let told = (funding.rate, funding.next_micros);
        if self.funding_told.get(&key) == Some(&told) {
            return;
        }
        self.funding_told.insert(key.clone(), told);
        tracing::info!(
            instrument = %key,
            rate = %funding.rate,
            interval_micros = funding.interval_micros,
            stated_micros = funding.stated_micros,
            next_micros = ?funding.next_micros,
            "the example algo reads the instrument's funding"
        );
    }
}

impl Algo for Quiet {
    fn declare(&self, scope: &Scope) -> Declared {
        Declared::market(scope.instruments(), [Kind::Quotes])
            .with_counters([COUNTER])
            .with_params([ParamSpec::int(PARAM, 1000)
                .range("1", "1000000")
                .group("Logging")
                .help("Quotes between two lines of its log")])
    }

    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {
        tracing::info!("the example algo started; it places nothing");
    }

    fn on_market(&mut self, ctx: &mut Ctx, envelope: &Envelope) {
        self.quotes += 1;
        if let (Some(venue), Some(ticker)) = (envelope.venue(), envelope.ticker()) {
            self.tell_costs(ctx, venue.as_str(), ticker.as_str());
        }
        ctx.count(COUNTER);
        if let Typed::Int(every) = ctx.param(PARAM)
            && self.quotes.is_multiple_of(every.unsigned_abs().max(1))
        {
            tracing::info!(quotes = self.quotes, "the example algo is still watching");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::algo::StatedFunding;
    use crate::testing::{Rig, SEC, instrument, n};

    #[test]
    fn it_tells_the_fee_rule_once_and_funding_when_it_changes_and_sends_nothing() {
        let mut rig = Rig::new();
        let mut quiet = Quiet::default();
        let (_, sent) = rig.run(|ctx| quiet.tell_costs(ctx, "hyperliquid", "X"));
        assert!(sent.is_empty());
        assert!(quiet.fees_told.contains("hyperliquid/X"));
        // No funding stated yet: nothing told of it.
        assert!(quiet.funding_told.is_empty());

        let stated = rig.now;
        rig.funding.insert(
            instrument(),
            StatedFunding {
                rate: n("0.0000125"),
                stated_micros: stated,
                next_micros: None,
            },
        );
        rig.run(|ctx| quiet.tell_costs(ctx, "hyperliquid", "X"));
        let first = *quiet.funding_told.get("hyperliquid/X").unwrap();
        assert_eq!(first.0, n("0.0000125"));
        assert!(
            first.1.is_some(),
            "paid on the interval: a next payment time"
        );

        // The same rate restated a second later, in the same interval: the
        // same thing told, so nothing new.
        rig.after(1);
        rig.funding.get_mut(&instrument()).unwrap().stated_micros = stated + SEC;
        rig.run(|ctx| quiet.tell_costs(ctx, "hyperliquid", "X"));
        assert_eq!(quiet.funding_told.get("hyperliquid/X"), Some(&first));

        // A new rate is told; the fee rule is not told again.
        rig.funding.get_mut(&instrument()).unwrap().rate = n("0.00002");
        let (_, sent) = rig.run(|ctx| quiet.tell_costs(ctx, "hyperliquid", "X"));
        assert!(sent.is_empty());
        assert_eq!(quiet.funding_told["hyperliquid/X"].0, n("0.00002"));
        assert_eq!(quiet.fees_told.len(), 1);
    }
}
