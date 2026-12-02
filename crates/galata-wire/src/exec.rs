//! **What the real algo order stream carries**
//! (`add-hyperliquid-algo-execution`): one command per message on
//! `exec.orders.<venue>.<alias>`, as galata-markets checked and published it,
//! and as galata-exec executes it.
//!
//! Every order is named by its client id (`algo_id`), which galata-markets
//! derives from the runner's id and the algo's number, so an amendment or a
//! cancel needs no venue id, and a repeat is told by its client id alone.

use serde::{Deserialize, Serialize};

use crate::{Account, Num, Side, Ticker, Venue};

/// The schema of a command message. A reader refuses one it does not know.
pub const SCHEMA: u32 = 1;

/// How long an order may rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    /// Rests until cancelled.
    Gtc,
    /// Fills at once or is cancelled.
    Ioc,
    /// Post-only: refused rather than crossing.
    Alo,
}

/// A new limit order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    /// The venue's client id: the algo's.
    pub cloid: String,
    /// The instrument, as the bus names it.
    pub ticker: Ticker,
    /// The dex, where the venue has more than one and it is not the main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// `Bid` buys, `Ask` sells.
    pub side: Side,
    /// In the instrument's unit.
    pub size: Num,
    /// The limit price. A market order is a limit at its worst price, `Ioc`.
    pub price: Num,
    /// How long it may rest.
    pub time_in_force: TimeInForce,
    /// Whether it may only reduce the strategy's own position: checked
    /// against the strategy, never sent to the venue.
    pub reduce_only: bool,
}

/// What galata-exec is asked to do.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    /// Place an order.
    Place(Place),
    /// Change a resting order's price, size or both.
    Amend {
        /// The order.
        cloid: String,
        /// The instrument, as placed.
        ticker: Ticker,
        /// The dex, as placed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dex: Option<String>,
        /// Its side, as placed.
        side: Side,
        /// The new price.
        price: Num,
        /// The new total size.
        size: Num,
    },
    /// Cancel one order.
    Cancel {
        /// The order.
        cloid: String,
        /// The instrument, as placed.
        ticker: Ticker,
        /// The dex, as placed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dex: Option<String>,
    },
    /// Cancel every open order of the message's strategy: an algo disabled,
    /// or its own cancel-all.
    CancelStrategy,
}

impl Command {
    /// Whether it adds risk: a placement or an amendment. A cancel never
    /// does, and is never refused for a halt, a cap or a stale view.
    pub fn adds(&self) -> bool {
        matches!(self, Command::Place(_) | Command::Amend { .. })
    }

    /// The order it names, where it names one.
    pub fn cloid(&self) -> Option<&str> {
        match self {
            Command::Place(p) => Some(&p.cloid),
            Command::Amend { cloid, .. } | Command::Cancel { cloid, .. } => Some(cloid),
            Command::CancelStrategy => None,
        }
    }
}

/// A command as the stream carries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// [`SCHEMA`].
    pub schema: u32,
    /// The account's venue.
    pub venue: Venue,
    /// The execution account, by alias.
    pub alias: Account,
    /// The algo that sent it.
    pub algo: String,
    /// Its strategy.
    pub strategy: String,
    /// When galata-markets received it.
    pub received_micros: i64,
    /// What to do.
    #[serde(flatten)]
    pub command: Command,
}

impl Message {
    /// The message id the stream refuses a repeat of: the account, the verb
    /// and the order, so a retried request is stored once.
    pub fn message_id(&self) -> String {
        let verb = match &self.command {
            Command::Place(_) => "place",
            Command::Amend { .. } => "amend",
            Command::Cancel { .. } => "cancel",
            Command::CancelStrategy => "cancel-strategy",
        };
        match self.command.cloid() {
            Some(cloid) => format!("{}:{verb}:{cloid}", self.alias),
            None => format!(
                "{}:{verb}:{}:{}",
                self.alias, self.strategy, self.received_micros
            ),
        }
    }
}

/// **One strategy's own view of a shared real account**
/// (`strategy-window`), published by galata-exec under
/// `strategies.<venue>.<alias>.<strategy>.<kind>`.
pub mod window {
    use serde::{Deserialize, Serialize};

    use crate::{Num, Side};

    /// `fills`: one of the strategy's fills.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct StrategyFill {
        /// The venue's coin name: `BTC`, `xyz:XYZ100`.
        pub coin: String,
        /// Its side.
        pub side: Side,
        /// How much filled.
        pub size: Num,
        /// At what price.
        pub price: Num,
        /// The order's client id.
        pub cloid: String,
        /// The venue's order id.
        pub order_id: String,
        /// The venue's trade id: a fill is published once.
        pub trade_id: String,
        /// When it filled, in ms.
        pub time_ms: u64,
        /// The fee it paid, where stated.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub fee: Option<Num>,
    }

    /// One position, at the strategy's own average cost.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct StrategyPosition {
        /// The coin.
        pub coin: String,
        /// Signed: long above zero.
        pub size: Num,
        /// The strategy's own average entry.
        pub entry_price: Num,
    }

    /// One open order.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OpenOrder {
        /// The coin.
        pub coin: String,
        /// Its side.
        pub side: Side,
        /// Its client id.
        pub cloid: String,
        /// The venue's order id.
        pub order_id: String,
        /// What is left of it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub remaining: Option<Num>,
        /// Its limit price.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub price: Option<Num>,
    }

    /// `positions`: the strategy's complete set.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Positions {
        /// As of when, in ms.
        pub as_of_ms: u64,
        /// Every position, none where flat.
        pub positions: Vec<StrategyPosition>,
    }

    /// `open_orders`: the strategy's complete set.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OpenOrders {
        /// As of when, in ms.
        pub as_of_ms: u64,
        /// Every open order.
        pub orders: Vec<OpenOrder>,
    }

    /// `refusals`: a command galata-exec refused before signing it, or the
    /// venue refused.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Refusal {
        /// The order, where the command named one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub cloid: Option<String>,
        /// Who refused: `exec` or `venue`.
        pub by: String,
        /// Why, in its words.
        pub reason: String,
        /// When, in ms.
        pub at_ms: u64,
    }

    /// The kinds a strategy's window carries, as their subjects name them.
    pub const KINDS: [&str; 4] = ["fills", "positions", "open_orders", "refusals"];
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn place() -> Message {
        Message {
            schema: SCHEMA,
            venue: Venue::new("hyperliquid").unwrap(),
            alias: Account::new("main_s1").unwrap(),
            algo: "a1".into(),
            strategy: "s1".into(),
            received_micros: 7,
            command: Command::Place(Place {
                cloid: "0x67610007000000010000000000000029".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side: Side::Bid,
                size: Num::from_str("0.001").unwrap(),
                price: Num::from_str("90000").unwrap(),
                time_in_force: TimeInForce::Alo,
                reduce_only: false,
            }),
        }
    }

    #[test]
    fn a_place_round_trips_with_its_tag() {
        let m = place();
        let json = serde_json::to_value(&m).unwrap();
        assert_eq!(json["command"], "place");
        assert_eq!(json["time_in_force"], "alo");
        let back: Message = serde_json::from_value(json).unwrap();
        assert_eq!(back, m);
        assert_eq!(
            m.message_id(),
            "main_s1:place:0x67610007000000010000000000000029"
        );
    }

    #[test]
    fn only_a_placement_or_an_amendment_adds_risk() {
        assert!(place().command.adds());
        let cancel = Command::Cancel {
            cloid: "0x01".into(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
        };
        assert!(!cancel.adds());
        assert!(!Command::CancelStrategy.adds());
    }
}
