//! **galata-exec** (`add-hyperliquid-algo-execution`): the one process that
//! holds a venue trading key and sends algos' orders to real sub-accounts.
//! It takes commands only from the `exec.orders` stream, which galata-markets
//! alone publishes, signs only orders, cancels, amendments and the cancel
//! deadline, and always names the sub-account.
//!
//! ```text
//!   bus      the order stream, the halts and the records, served until stopped
//!   accounts which sub-accounts it trades, resolved by alias, and its wallet
//!   exec     one venue's executor: commands, start cancel, deadline, halts, cap
//!   guard    cancels every open order while galata-exec's heartbeat is stale
//!   run      the request budget, status files, and what a start reads
//!   config   [exec.<venue>], checked against the ledger and the venue's budget
//!   sign     an action signed the way Hyperliquid checks it, with its vault
//!   standin  a stand-in venue, for its tests
//!   venue    the venue over HTTPS, and its signer and nonces
//!   window   each strategy's own fills and positions, reconciled with the venue
//! ```

#![deny(missing_docs)]

pub mod accounts;
pub mod adapter;
pub mod bus;
pub mod checkpoint;
pub mod config;
pub mod derive;
pub mod derive_exec;
pub mod derive_guard;
pub mod derive_mmp;
pub mod derive_order;
pub mod derive_pace;
pub mod derive_renew;
pub mod derive_serve;
pub mod derive_sign;
pub mod derive_standin;
pub mod exec;
pub mod guard;
pub mod round;
pub mod run;
pub mod sign;
pub mod standin;
pub mod venue;
pub mod window;

#[cfg(test)]
mod both_venues;
mod live_checkpoint;
mod startup;
mod worker;
