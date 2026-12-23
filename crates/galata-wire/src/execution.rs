//! What an instrument is, as execution names it.

use serde::{Deserialize, Serialize};

/// Execution product.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum Product {
    /// Perpetual future.
    Perpetual,
    /// Listed option.
    Option,
    /// Cash instrument.
    Spot,
}
