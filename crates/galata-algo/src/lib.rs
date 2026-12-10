#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod algo;
pub mod bus;
pub mod core;
pub mod costs;
pub mod example;
pub mod ids;
pub mod markets;
pub mod real;
pub mod report;
pub mod run;

pub use algo::{
    Algo, Book, Chain, ChainListing, ClassLimits, Ctx, Declared, Instrument, Intent, Limits,
    ListedOption, Order, Pricing, RecordLimits, Scope, SignalAsk, SignalRow, TimeInForce,
};
pub use galata_wire::params::{ParamSpec, Per, Riskier, Typed};
pub use run::{Registry, Settings, main, run};
