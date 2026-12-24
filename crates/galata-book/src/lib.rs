//! **galata-book: the rules every service that values or accounts for a book
//! shares** (`consolidate-valuation`, `holding-factors`,
//! `position-accounting`).
//!
//! - [`assets`]: how an asset is named, through the committed `[risk_assets]`
//!   table: a stablecoin carries no factor, an alias values a wrapped token as
//!   its underlying;
//! - [`holdings`]: what a holding is a holding of, by product: its factor, its
//!   leg and its units, and [`holdings::to_quant`], the one place a holding
//!   becomes galata-quant's input to value;
//! - [`spot`]: a Hyperliquid spot pair named by its token;
//! - [`accounting`]: fills into positions by average cost, in exact decimals,
//!   with unknown entries carried; a payment split by signed share; a
//!   period's difference;
//! - [`bookings`]: every venue's record in one form, with what could not be
//!   converted and why.
//!
//! The arithmetic of value (exposure, greeks, stress losses) is galata-quant's
//! (`valuation`); the rules here say what it is applied to. galata-risk,
//! galata-markets and galata-paper use these, so a holding is named, and a
//! position kept, alike wherever it is shown.

pub mod accounting;
pub mod assets;
pub mod bookings;
pub mod holdings;
pub mod spot;
