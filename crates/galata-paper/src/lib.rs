//! **Paper trading** (`add-paper-trading`): hypothetical orders executed
//! against the market data Galata captures, published as accounts in the
//! vocabulary every reader already understands.
//!
//! ```text
//!   core    pure: fold(state, input) -> (state, envelopes). No clock, no I/O.
//!   fees    each venue's base fee rule, with its source
//!   store   its own record: the journal, the checkpoint, the cursor
//!   runner  the engine between its two streams and its record
//!   run     the service: the runner on the bus, publishing and projecting
//! ```
//!
//! The core's time is the market's: the newest receipt time it has been fed.
//! So the same inputs give the same outputs on any machine, at any speed —
//! which is what lets a restart replay a journal, and a backtest reuse it.

pub mod core;
pub mod fees;
pub mod run;
pub mod runner;
pub mod store;
