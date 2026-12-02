//! **galata-exec** (`add-hyperliquid-algo-execution`): the one process that
//! holds a venue trading key and sends algos' orders to real sub-accounts.
//! It takes commands only from the `exec.orders` stream, which galata-markets
//! alone publishes, signs only orders, cancels, amendments and the cancel
//! deadline, and always names the sub-account.
//!
//! ```text
//!   sign   an action signed the way Hyperliquid checks it, with its vault
//! ```

#![deny(missing_docs)]

pub mod sign;
