//! **The example algo**: it watches its scope's quotes and places nothing. The runner runs it end to end in tests; a deployment needs
//! no algo of the owner's to have one to run. It declares one counter,
//! `quotes`, and adds to it on each quote, as an algo counts its own events;
//! and one param, `log_every`, the quotes between two lines of its log, as an
//! algo declares what it can be tuned by (`add-algo-params`).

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

    fn on_market(&mut self, ctx: &mut Ctx, _envelope: &Envelope) {
        self.quotes += 1;
        ctx.count(COUNTER);
        if let Typed::Int(every) = ctx.param(PARAM)
            && self.quotes.is_multiple_of(every.unsigned_abs().max(1))
        {
            tracing::info!(quotes = self.quotes, "the example algo is still watching");
        }
    }
}
