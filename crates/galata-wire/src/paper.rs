//! **What the paper order stream carries** (`add-paper-trading`): one command
//! per message on `paper.orders.<alias>`, as galata-markets checked and
//! published it (`paper-orders-api`), and as galata-paper executes it.
//!
//! Here rather than in galata-paper, as the watchlist's entry is here: a
//! message on the bus is vocabulary, and the publisher and the reader must not
//! keep two copies of it.

use crate::{Account, Num, Side, Ticker, Venue};
use serde::{Deserialize, Serialize};

/// The schema of a command message. A reader refuses one it does not know.
pub const SCHEMA: u32 = 1;

/// How an order is priced.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    /// Fill at once at the touch, within the band around mid, or not at all.
    Market,
    /// Fill at the limit price or better; rest what does not fill at once.
    Limit,
}

impl OrderType {
    /// The spelling an order row carries.
    pub fn as_str(&self) -> &'static str {
        match self {
            OrderType::Market => "market",
            OrderType::Limit => "limit",
        }
    }
}

/// How long an order may rest.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForce {
    /// Good till cancelled: what does not fill at once rests.
    Gtc,
    /// Immediate or cancel: what does not fill at once is cancelled.
    Ioc,
}

impl TimeInForce {
    /// The spelling an order row carries.
    pub fn as_str(&self) -> &'static str {
        match self {
            TimeInForce::Gtc => "gtc",
            TimeInForce::Ioc => "ioc",
        }
    }
}

/// A new order, as galata-markets accepted it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Place {
    /// The id galata-markets assigned: a ULID.
    pub order_id: String,
    /// The client's own id, which made the request idempotent.
    pub client_order_id: String,
    /// The instrument's venue.
    pub venue: Venue,
    /// The instrument, as the bus names it.
    pub ticker: Ticker,
    /// `Bid` buys, `Ask` sells.
    pub side: Side,
    /// In the instrument's unit: coins, contracts.
    pub size: Num,
    /// Market or limit.
    pub order_type: OrderType,
    /// The limit price; required for a limit, ignored for a market order.
    pub limit_price: Option<Num>,
    /// Good till cancelled, or immediate or cancel.
    pub time_in_force: TimeInForce,
    /// Whether it may only reduce the account's net position.
    pub reduce_only: bool,
    /// The strategy it was placed with: always stated, the venue's name when
    /// the client gave none.
    pub strategy: String,
}

/// One command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "command", rename_all = "snake_case")]
pub enum Command {
    /// Open the account with this much USDC: its first epoch.
    Create {
        /// The starting cash.
        cash: Num,
    },
    /// Cancel every open order, drop every holding, and start the next epoch
    /// with this much USDC.
    Reset {
        /// The new epoch's starting cash.
        cash: Num,
    },
    /// Place an order.
    Place(Place),
    /// Change a resting limit's price, size or both.
    Amend {
        /// The order.
        order_id: String,
        /// The new limit price.
        price: Option<Num>,
        /// The new total size, filled part included.
        size: Option<Num>,
    },
    /// Cancel one open order.
    Cancel {
        /// The order.
        order_id: String,
    },
    /// Cancel every open order of the account.
    CancelAll,
}

/// A command as the stream carries it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Message {
    /// [`SCHEMA`].
    pub schema: u32,
    /// The paper account.
    pub alias: Account,
    /// The client whose token placed it: `controlboard`, `operator`.
    pub client: String,
    /// When galata-markets received it.
    pub received_micros: i64,
    /// What to do.
    #[serde(flatten)]
    pub command: Command,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn a_place_round_trips_with_its_tag() {
        let message = Message {
            schema: SCHEMA,
            alias: Account::new("alpha").unwrap(),
            client: "operator".into(),
            received_micros: 7,
            command: Command::Place(Place {
                order_id: "01J0000000000000000000000A".into(),
                client_order_id: "c-1".into(),
                venue: Venue::new("hyperliquid").unwrap(),
                ticker: Ticker::new("BTC").unwrap(),
                side: Side::Bid,
                size: Num::from_str("0.5").unwrap(),
                order_type: OrderType::Limit,
                limit_price: Some(Num::from_str("100").unwrap()),
                time_in_force: TimeInForce::Gtc,
                reduce_only: false,
                strategy: "hyperliquid".into(),
            }),
        };
        let json = serde_json::to_string(&message).unwrap();
        assert!(json.contains("\"command\":\"place\""), "{json}");
        assert!(json.contains("\"size\":\"0.5\""), "money is text: {json}");
        assert_eq!(serde_json::from_str::<Message>(&json).unwrap(), message);
    }

    #[test]
    fn a_cancel_all_carries_no_body() {
        let json = r#"{"schema":1,"alias":"alpha","client":"operator","received_micros":1,"command":"cancel_all"}"#;
        let message: Message = serde_json::from_str(json).unwrap();
        assert_eq!(message.command, Command::CancelAll);
    }
}
