//! **galata-risk: the book's risk across every venue** (`add-risk-controls`).
//!
//! Reads the book from galata-markets alone — positions, daily candles,
//! prices — nets it by risk factor across venues, measures it with
//! galata-quant (EWMA Σ over the held factors, 1-day VaR at 99%, each
//! factor's component), evaluates the owner's three limits, and publishes
//! each measurement and each change of a limit's state to the bus, where
//! galata-markets serves them. It computes no figure galata-quant does not,
//! and decides nothing but a limit's state.
//!
//! The pure core — [`book`], [`measure`], [`limits`], [`message`] — reads no
//! clock and no network; the binary does both.

pub mod assets;
pub mod book;
pub mod books;
pub mod follow;
pub mod limits;
pub mod markets;
pub mod measure;
pub mod message;
pub mod nonlinear;
pub mod paper;
pub mod strategies;
