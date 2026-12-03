#![doc = include_str!("../README.md")]
#![warn(missing_docs)]

pub mod algo;
pub mod bus;
pub mod core;
pub mod example;
pub mod ids;
pub mod markets;
pub mod real;
pub mod report;
pub mod run;

pub use algo::{
    Algo, Book, Ctx, Declared, Instrument, Intent, Limits, Order, Pricing, Scope, SignalAsk,
    SignalRow, TimeInForce,
};
pub use run::{Registry, Settings, main, run};
