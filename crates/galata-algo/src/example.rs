//! **The example algo**: it watches its scope's quotes and places nothing. The runner runs it end to end in tests; a deployment needs
//! no algo of the owner's to have one to run.

use galata_wire::{Envelope, Kind};

use crate::algo::{Algo, Book, Ctx, Declared, Scope};

/// The name the example is registered under.
pub const NAME: &str = "example";

/// Watches its scope's quotes, counting them, and places nothing.
#[derive(Debug, Default)]
pub struct Quiet {
    /// How many quotes it has seen.
    pub quotes: u64,
}

impl Algo for Quiet {
    fn declare(&self, scope: &Scope) -> Declared {
        Declared::market(scope.instruments(), [Kind::Quotes])
    }

    fn on_start(&mut self, _ctx: &mut Ctx, _book: &Book) {
        tracing::info!("the example algo started; it places nothing");
    }

    fn on_market(&mut self, _ctx: &mut Ctx, _envelope: &Envelope) {
        self.quotes += 1;
    }
}
