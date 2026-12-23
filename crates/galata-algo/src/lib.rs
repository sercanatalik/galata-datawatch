#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod algo;
pub mod bus;
pub mod core;
pub mod costs;
pub mod example;
pub mod exits;
pub mod ids;
pub mod managed;
pub mod markets;
pub mod real;
pub mod report;
pub mod run;
pub mod sizing;
pub mod slot;
pub mod target;
#[cfg(test)]
pub(crate) mod testing;
pub mod tracked;

pub use algo::{
    Algo, Book, Chain, ChainListing, ClassLimits, Ctx, Declared, Instrument, Intent, Limits,
    ListedOption, Order, Pricing, RecordLimits, Scope, SignalAsk, SignalRow, TimeInForce,
};
pub use galata_wire::params::{ParamSpec, Per, Riskier, Typed};
pub use run::{Registry, Settings, main, run};
