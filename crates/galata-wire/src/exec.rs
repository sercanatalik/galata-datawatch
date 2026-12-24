//! **What the real algo order stream carries**
//! (`add-hyperliquid-algo-execution`): one command per message on
//! `exec.orders.<venue>.<alias>`, as galata-markets checked and published it,
//! and as galata-exec executes it.
//!
//! Every order is named by its client id (`algo_id`), which galata-markets
//! derives from the runner's id and the algo's number, so an amendment or a
//! cancel needs no venue id, and a repeat is told by its client id alone.
//!
//! The same stream carries **a client's orders on a shared account**
//! (`shared-account-orders`): a message naming its [`Message::client`], whose
//! order is named by a client id of its own mark (`client_id`).

use serde::{Deserialize, Serialize};

use crate::{Account, Num, Side, Ticker, Venue};

/// The schema of a command message. A reader refuses one it does not know.
pub const SCHEMA: u32 = 1;

/// **The schema of a placement that carries a trigger** (`protective-orders`,
/// design D4): a take-profit or stop-loss on a held position, or an entry
/// carrying trigger prices. A number of its own, because a reader from before
/// triggers ignores a field it does not know and would sign such a command as
/// a plain limit order. It refuses a schema it does not know instead, so the
/// number is what keeps an old reader from misreading one. Every other
/// command stays [`SCHEMA`], byte for byte.
pub const SCHEMA_TRIGGER: u32 = 2;

/// **The schema of a TWAP order's commands** (`twap-orders`, design D8): its
/// placement and its cancel. A number of its own, so that a reader from before
/// TWAPs refuses one by its schema as well as by its unknown tag, and never
/// reads it as anything else. Every other command keeps its schema.
pub const SCHEMA_TWAP: u32 = 3;

/// **The schema of an owner's order action** (`add-telegram-app`, design
/// D7): an amend or cancel of a shared account's order named by the venue's
/// id. A number of its own, so a reader from before them refuses one rather
/// than reading it as anything else.
pub const SCHEMA_OWNER: u32 = 4;

/// **The clients that act on any order of a shared account that no algo
/// placed**, by the venue's id for it (`shared-account-orders`, "The owner's
/// clients act on any non-algo order of a shared account"): the desk and the
/// Telegram app, which the owner works. Every other client acts on its own
/// orders alone.
pub const OWNER_CLIENTS: [&str; 2] = ["desk", "telegram"];

/// The word for an order no galata client placed: one placed on the venue.
pub const PLACED_ON_THE_VENUE: &str = "venue";

/// Which way a trigger closes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriggerKind {
    /// Closes once the price is on the profitable side of the trigger.
    TakeProfit,
    /// Closes once the price is on the losing side of the trigger.
    StopLoss,
}

impl TriggerKind {
    /// As a request and the venue's `tpsl` name it.
    pub fn word(self) -> &'static str {
        match self {
            TriggerKind::TakeProfit => "take_profit",
            TriggerKind::StopLoss => "stop_loss",
        }
    }
}

/// **A trigger on a held position**: closes the whole position at market
/// once the price reaches it. The placement's `size` is zero, which the venue
/// reads as "whatever the position is then", and its `price` is the trigger
/// price.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trigger {
    /// Take-profit or stop-loss.
    pub kind: TriggerKind,
    /// The price that triggers it.
    pub price: Num,
}

/// **Trigger prices an entry carries**: each becomes a reduce-only market
/// trigger of the entry's size, taking effect when the entry fills.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attached {
    /// The take-profit's trigger price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub take_profit: Option<Num>,
    /// The stop-loss's trigger price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop_loss: Option<Num>,
}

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
    /// Whether the venue's own reduce-only flag is sent with it: a client's
    /// reduce-only order on a shared account, which is measured against the
    /// account's position and enforced by the venue. Never an algo's, since
    /// the venue nets every strategy. Absent is `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub venue_reduce_only: bool,
    /// **A trigger on a held position** (`protective-orders`): this is then
    /// no limit order. Absent on every other placement, and on every one
    /// stored before triggers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger: Option<Trigger>,
    /// **Trigger prices this entry carries.** Absent on every other
    /// placement, and on every one stored before triggers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attached: Option<Attached>,
}

impl Place {
    /// Whether it carries a trigger of either shape: what
    /// [`SCHEMA_TRIGGER`] marks.
    pub fn bears_trigger(&self) -> bool {
        self.trigger.is_some() || self.attached.is_some()
    }
}

/// What serde leaves out: a flag that is not set.
fn is_false(flag: &bool) -> bool {
    !*flag
}

/// **A TWAP order** (`twap-orders`): the venue's own time-weighted order,
/// sliced by the venue over `minutes`. It has no price: the venue's slippage
/// cap is the only price guard on its slices. Randomised slicing is always
/// off, so it is not a field.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlaceTwap {
    /// galata's client id for it. The venue's TWAP action carries none: the
    /// TWAP is joined to this id through galata's record of its TWAP id.
    pub cloid: String,
    /// The instrument, as the bus names it.
    pub ticker: Ticker,
    /// The dex, where the venue has more than one and it is not the main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// `Bid` buys, `Ask` sells.
    pub side: Side,
    /// The total size, in the instrument's unit.
    pub size: Num,
    /// How long the venue slices it over, in whole minutes.
    pub minutes: u32,
    /// **The newest mid galata-markets valued it at**: it has no price, and
    /// galata-exec, which holds no market data, checks its limits again at
    /// this figure.
    pub mid: Num,
    /// Whether the venue's reduce-only flag is sent with it, measured against
    /// the account's position. Absent is `false`.
    #[serde(default, skip_serializing_if = "is_false")]
    pub venue_reduce_only: bool,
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
        /// Whether the order was placed with the venue's reduce-only flag,
        /// which an amendment then keeps: a client's reduce-only order.
        /// Absent is `false`, as every algo's is.
        #[serde(default, skip_serializing_if = "is_false")]
        venue_reduce_only: bool,
        /// **The order is a trigger of this kind** (`protective-orders`): the
        /// new `price` is then its trigger price, and the venue's order stays
        /// a reduce-only market trigger. Absent for every limit order, so an
        /// amendment stored before triggers reads as it did. Written under
        /// [`SCHEMA_TRIGGER`]: a reader from before would amend the trigger
        /// into a limit order.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger: Option<TriggerKind>,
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
    /// or its own cancel-all. **A client's leaves its protective orders
    /// resting** (`shared-account-orders`): "cancel everything" is the request
    /// most likely to strip protection by accident.
    CancelStrategy,
    /// **A client's cancel-all that asks for its protective orders too.**
    /// Written under [`SCHEMA_TRIGGER`].
    CancelStrategyProtective,
    /// **Start a TWAP order** (`twap-orders`). Written under [`SCHEMA_TWAP`].
    PlaceTwap(PlaceTwap),
    /// **Stop a running TWAP order**, named by galata's client id for it:
    /// galata-exec finds its venue TWAP id in galata's record. Written under
    /// [`SCHEMA_TWAP`].
    CancelTwap {
        /// galata's client id for the TWAP.
        cloid: String,
        /// The instrument, as placed.
        ticker: Ticker,
        /// The dex, as placed.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dex: Option<String>,
    },
    /// **An owner's amendment of any non-algo order on a shared account**,
    /// named by the venue's id (`add-telegram-app`, design D7): another
    /// client's, or one placed on the venue. Written under [`SCHEMA_OWNER`].
    AmendOid {
        /// The venue's id for the order.
        oid: String,
        /// The order's own client id, where it has one, which the amended
        /// order keeps: it stays the original client's.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cloid: Option<String>,
        /// Whose the order is: a client's name, or [`PLACED_ON_THE_VENUE`].
        of: String,
        /// The login the acting client acts for, where it states one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        login: Option<String>,
        /// The instrument, as the venue lists the order.
        ticker: Ticker,
        /// The dex, as the venue lists the order.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dex: Option<String>,
        /// Its side, as listed.
        side: Side,
        /// The new price; a trigger's new trigger price.
        price: Num,
        /// The new total size; zero for a trigger on the whole position.
        size: Num,
        /// Whether the venue lists it reduce-only, which it then stays.
        #[serde(default, skip_serializing_if = "is_false")]
        venue_reduce_only: bool,
        /// The order is a trigger of this kind.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        trigger: Option<TriggerKind>,
    },
    /// **An owner's cancel of any non-algo order on a shared account**, named
    /// by the venue's id. Written under [`SCHEMA_OWNER`].
    CancelOid {
        /// The venue's id for the order.
        oid: String,
        /// The order's own client id, where it has one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cloid: Option<String>,
        /// Whose the order is: a client's name, or [`PLACED_ON_THE_VENUE`].
        of: String,
        /// The login the acting client acts for, where it states one.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        login: Option<String>,
        /// The instrument, as the venue lists the order.
        ticker: Ticker,
        /// The dex, as the venue lists the order.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        dex: Option<String>,
    },
}

impl Command {
    /// Whether it adds risk: a placement or an amendment. A cancel never
    /// does, and is never refused for a halt, a cap or a stale view.
    pub fn adds(&self) -> bool {
        matches!(
            self,
            Command::Place(_)
                | Command::Amend { .. }
                | Command::PlaceTwap(_)
                | Command::AmendOid { .. }
        )
    }

    /// The schema a message carrying it states: [`SCHEMA_TRIGGER`] for a
    /// placement that bears a trigger, [`SCHEMA`] for everything else.
    pub fn schema(&self) -> u32 {
        match self {
            Command::Place(p) if p.bears_trigger() => SCHEMA_TRIGGER,
            Command::Amend {
                trigger: Some(_), ..
            }
            | Command::CancelStrategyProtective => SCHEMA_TRIGGER,
            Command::PlaceTwap(_) | Command::CancelTwap { .. } => SCHEMA_TWAP,
            Command::AmendOid { .. } | Command::CancelOid { .. } => SCHEMA_OWNER,
            _ => SCHEMA,
        }
    }

    /// The order it names by galata's client id, where it names one. An
    /// owner's action names its order by the venue's id instead
    /// ([`Command::oid`]).
    pub fn cloid(&self) -> Option<&str> {
        match self {
            Command::Place(p) => Some(&p.cloid),
            Command::Amend { cloid, .. }
            | Command::Cancel { cloid, .. }
            | Command::CancelTwap { cloid, .. } => Some(cloid),
            Command::PlaceTwap(t) => Some(&t.cloid),
            Command::CancelStrategy
            | Command::CancelStrategyProtective
            | Command::AmendOid { .. }
            | Command::CancelOid { .. } => None,
        }
    }

    /// The venue's id of the order an owner's action names.
    pub fn oid(&self) -> Option<&str> {
        match self {
            Command::AmendOid { oid, .. } | Command::CancelOid { oid, .. } => Some(oid),
            _ => None,
        }
    }

    /// **An owner's amendment as the amendment it is checked as**: the same
    /// order, price, size and kind under [`Command::Amend`], so the checks a
    /// client's own amendment passes are the ones it passes
    /// (`shared-account-orders`, "Owner order actions keep the client
    /// checks"). Nothing for every other command.
    pub fn as_amend(&self) -> Option<Command> {
        let Command::AmendOid {
            oid,
            cloid,
            ticker,
            dex,
            side,
            price,
            size,
            venue_reduce_only,
            trigger,
            ..
        } = self
        else {
            return None;
        };
        Some(Command::Amend {
            cloid: cloid.clone().unwrap_or_else(|| format!("oid:{oid}")),
            ticker: ticker.clone(),
            dex: dex.clone(),
            side: *side,
            price: *price,
            size: *size,
            venue_reduce_only: *venue_reduce_only,
            trigger: *trigger,
        })
    }
}

/// **galata's record of a TWAP it started** (`twap-orders`, design D2): the
/// venue's TWAP id joined to the client, the client id and the strategy, so
/// that a halt and the guard can tell galata's running TWAPs from hand ones,
/// and a slice's fill, which bears no client id, is attributed. It holds no
/// size or price: its figures are the venue's to state.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TwapRecord {
    /// The account's venue.
    pub venue: Venue,
    /// The shared account, by alias.
    pub alias: Account,
    /// The venue's id for the TWAP: what its slices' fills carry.
    pub twap_id: u64,
    /// The client that placed it.
    pub client: String,
    /// galata's client id for it, as the client names it.
    pub cloid: String,
    /// The strategy its fills belong to.
    pub strategy: String,
    /// The instrument, as the bus names it.
    pub ticker: Ticker,
    /// The dex, where it is not the main.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dex: Option<String>,
    /// When galata-exec recorded it.
    pub recorded_micros: i64,
}

impl TwapRecord {
    /// Its key in the record's bucket: `<venue>.<alias>.<twap id>`.
    pub fn key(&self) -> String {
        twap_key(self.venue.as_str(), self.alias.as_str(), self.twap_id)
    }
}

/// The key of one TWAP's record: `<venue>.<alias>.<twap id>`.
pub fn twap_key(venue: &str, alias: &str, twap_id: u64) -> String {
    format!("{venue}.{alias}.{twap_id}")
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
    /// The algo that sent it. Empty where a client did.
    pub algo: String,
    /// **The client that sent it**, where no algo did: a client's order on a
    /// shared account (`shared-account-orders`). Absent for an algo's, so a
    /// command stored before the field existed reads as it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client: Option<String>,
    /// Its strategy.
    pub strategy: String,
    /// When galata-markets received it.
    pub received_micros: i64,
    /// What to do.
    #[serde(flatten)]
    pub command: Command,
}

impl Message {
    /// **Whether a reader that knows triggers may read it**: the schema is
    /// the one its command calls for. A trigger under [`SCHEMA`] would have
    /// been signed as a limit order by a reader from before; a plain command
    /// under [`SCHEMA_TRIGGER`] is one nothing here writes. Both are refused,
    /// with the reason.
    pub fn schema_read(&self) -> Result<(), String> {
        let calls_for = self.command.schema();
        match self.schema {
            stated if stated == calls_for => Ok(()),
            SCHEMA | SCHEMA_TRIGGER | SCHEMA_TWAP | SCHEMA_OWNER => Err(format!(
                "schema {} does not match its command, which is written under {calls_for}",
                self.schema
            )),
            other => Err(format!(
                "schema {other} is not one this reader knows ({SCHEMA}, {SCHEMA_TRIGGER}, \
                 {SCHEMA_TWAP}, {SCHEMA_OWNER})"
            )),
        }
    }

    /// The message id the stream refuses a repeat of: the account, the verb
    /// and the order, so a retried request is stored once.
    pub fn message_id(&self) -> String {
        let verb = match &self.command {
            Command::Place(_) => "place",
            Command::Amend { .. } => "amend",
            Command::Cancel { .. } => "cancel",
            Command::CancelStrategy => "cancel-strategy",
            Command::CancelStrategyProtective => "cancel-strategy-protective",
            Command::PlaceTwap(_) => "place-twap",
            Command::CancelTwap { .. } => "cancel-twap",
            Command::AmendOid { .. } => "amend-oid",
            Command::CancelOid { .. } => "cancel-oid",
        };
        if let Some(oid) = self.command.oid() {
            return format!("{}:{verb}:{oid}", self.alias);
        }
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
    use std::collections::BTreeMap;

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
        /// Its limit price; a trigger's trigger price.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub price: Option<Num>,
        /// **The kind of trigger it is**, where it is one
        /// (`protective-orders`). Absent for a limit order, and on a set
        /// written before triggers.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub trigger: Option<crate::exec::TriggerKind>,
        /// **A running TWAP order** (`twap-orders`): `cloid` is galata's
        /// client id for it, `order_id` the venue's TWAP id, `remaining`
        /// what its slices have yet to fill. Absent is `false`, as on every
        /// set written before TWAPs. Listed here so that a client's limits
        /// count it as they count a resting order.
        #[serde(default, skip_serializing_if = "is_false")]
        pub twap: bool,
    }

    fn is_false(flag: &bool) -> bool {
        !*flag
    }

    /// `positions`: the strategy's complete set.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct Positions {
        /// As of when, in ms.
        pub as_of_ms: u64,
        /// Every position, none where flat.
        pub positions: Vec<StrategyPosition>,
        /// **Each coin whose position was resynced to the venue's**, with
        /// when it last was, in ms (`resync-algo-to-venue`, design D5): a
        /// trade no algo placed, or a difference no fill explained, taken as
        /// this strategy's. Every set carries them all, so a reader hands
        /// each resync on once, however many sets it missed. Absent where
        /// none, and on a set written before resyncs existed.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        pub resynced: BTreeMap<String, u64>,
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

    /// `order_updates`: what became of one of a client's orders on a shared
    /// account (`shared-account-orders`), published under the client's
    /// reserved name, `strategies.<venue>.<alias>.client-<name>.order_updates`.
    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    pub struct OrderUpdate {
        /// The order's venue client id.
        pub cloid: String,
        /// The venue's order id, once known.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub order_id: Option<String>,
        /// Who says so: `exec` for what galata-exec did with a command,
        /// `venue` for the venue's own word on the order.
        pub by: String,
        /// galata-exec's word (`resting`, `filled`, `amended`, `cancelled`),
        /// or the venue's own status (`open`, `filled`, `canceled`, ...).
        pub status: String,
        /// The coin, where stated.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub coin: Option<String>,
        /// Its side, where stated.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub side: Option<Side>,
        /// The size as placed, where stated.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub size: Option<Num>,
        /// What is left of it, where stated.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub remaining: Option<Num>,
        /// Its limit price, where stated.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub price: Option<Num>,
        /// Whether it was sent with the venue's reduce-only flag: stated by
        /// galata-exec on a placement or an amendment, so that a later
        /// amendment keeps it.
        #[serde(default, skip_serializing_if = "super::is_false")]
        pub reduce_only: bool,
        /// **The kind of trigger it is**, where it is one: stated by
        /// galata-exec on a placement or an amendment, so that a later
        /// amendment keeps it. Absent for a limit order.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub trigger: Option<crate::exec::TriggerKind>,
        /// **Why**, where there is a reason beyond the status: who asked for
        /// a cancel galata-exec made (`client`, `operator`, `galata-exec`),
        /// or the venue's own reason for one it made. Absent where none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub reason: Option<String>,
        /// **A TWAP order's update** (`twap-orders`): `status` is then
        /// `running`, `finished`, `cancelled` or `refused`, and `size` its
        /// total. Absent is `false`, as on every update written before TWAPs.
        #[serde(default, skip_serializing_if = "super::is_false")]
        pub twap: bool,
        /// A TWAP's length, in minutes. Absent for every other order.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pub minutes: Option<u32>,
        /// When, in ms.
        pub at_ms: u64,
    }

    /// The kinds a client's reserved name carries. No positions: a client's
    /// orders are checked against the account's own position, and the
    /// strategies' books are galata-markets' drill-down's.
    pub const CLIENT_KINDS: [&str; 4] = ["order_updates", "fills", "open_orders", "refusals"];
}

/// **The checks a real algo order passes before it is signed**
/// (`algo-pretrade-checks`), the same at galata-markets and again at
/// galata-exec. Pure: each caller gathers the view, these judge it.
pub mod checks {
    use std::collections::BTreeMap;

    use crate::{Num, Side};

    use super::window::{OpenOrder, StrategyPosition};
    use super::{Command, Place, TimeInForce, TriggerKind};

    /// An algo's limits, in US dollars.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Limits {
        /// The most one order may be worth.
        pub order_usd: Num,
        /// The most its position in one instrument may be worth.
        pub instrument_usd: Num,
        /// The most its positions together may be worth.
        pub gross_usd: Num,
    }

    /// What the account looks like to a command's strategy.
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct View {
        /// The strategy's own positions.
        pub positions: Vec<StrategyPosition>,
        /// Every strategy's open orders on the account, by strategy.
        pub open_orders: BTreeMap<String, Vec<OpenOrder>>,
        /// Coins whose strategies do not sum to the venue's position.
        pub mismatched: Vec<String>,
        /// Whether the strategy window is rebuilt.
        pub rebuilt: bool,
        /// Why the account's history cannot be trusted, where it cannot:
        /// its stream down, its fills lost.
        pub untrusted: Option<String>,
        /// **The venue's newest pricing of each option** the command or the
        /// strategy's positions name, by coin (`add-derive-algo-execution`,
        /// design D7). An option left out has none.
        pub pricing: BTreeMap<String, Greeks>,
        /// **Each underlying's newest mark** `S`, by underlying, with when:
        /// what an option's or a perpetual's dollar figures are measured at.
        pub marks: BTreeMap<String, (Num, i64)>,
        /// The moment the view was gathered, micros: what pricing's age is
        /// measured from.
        pub now_micros: i64,
    }

    /// **The most pricing may age** before a new option order is refused
    /// (`algo-pretrade-checks`, "An option order needs fresh pricing"): two
    /// minutes, the bound `option-risk` holds a measurement to.
    pub const PRICING_FRESH_MICROS: i64 = 120_000_000;

    /// **One option's greeks**, as the venue priced it, and when.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct Greeks {
        /// Per contract.
        pub delta: Num,
        /// Per contract, per unit of the underlying.
        pub gamma: Num,
        /// Per contract, per volatility point.
        pub vega: Num,
        /// When the venue priced it, micros.
        pub at_micros: i64,
    }

    /// **The underlying of an option's name**, `<CCY>-<YYYYMMDD>-<STRIKE>-<C|P>`
    /// with an optional risk-universe part: the currency. `None` for any
    /// other name.
    pub fn option_underlying(coin: &str) -> Option<&str> {
        let parts: Vec<&str> = coin.split('-').collect();
        let well_formed = matches!(parts.len(), 4 | 5)
            && !parts[0].is_empty()
            && parts[0]
                .chars()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
            && parts[1].len() == 8
            && parts[1].chars().all(|c| c.is_ascii_digit())
            && matches!(parts[3], "C" | "P");
        well_formed.then_some(parts[0])
    }

    /// **The underlying an instrument's greeks count toward**: an option's
    /// currency, or a `<CCY>-PERP` perpetual's. `None` for an instrument
    /// outside any option chain, whose limits are its dollar figures alone.
    pub fn underlying(coin: &str) -> Option<&str> {
        option_underlying(coin).or_else(|| coin.strip_suffix("-PERP"))
    }

    /// **An algo's greek limits for one underlying**, in US dollars: net
    /// delta, gamma per 1% move and vega per volatility point.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub struct GreekLimits {
        /// The most its net delta may be, either way.
        pub delta_usd: Num,
        /// The most its gamma per 1% move may be, either way.
        pub gamma_usd: Num,
        /// The most its vega per volatility point may be, either way.
        pub vega_usd: Num,
    }

    /// **The pricing gate**: an option's pricing, and its underlying's mark,
    /// no older than [`PRICING_FRESH_MICROS`]. Names the option and what is
    /// stale or missing.
    fn fresh(coin: &str, view: &View) -> Result<(Greeks, Num), String> {
        let underlying = option_underlying(coin).unwrap_or(coin);
        let stale = |at: i64| view.now_micros.saturating_sub(at) > PRICING_FRESH_MICROS;
        let greeks = view
            .pricing
            .get(coin)
            .ok_or_else(|| format!("{coin} has no venue pricing to measure it by"))?;
        if stale(greeks.at_micros) {
            return Err(format!(
                "{coin}'s venue pricing is {} s old, older than {} s",
                view.now_micros.saturating_sub(greeks.at_micros) / 1_000_000,
                PRICING_FRESH_MICROS / 1_000_000
            ));
        }
        let (mark, at) = view
            .marks
            .get(underlying)
            .ok_or_else(|| format!("{coin}'s underlying {underlying} has no mark"))?;
        if stale(*at) {
            return Err(format!(
                "{underlying}'s mark is {} s old, older than {} s, so {coin} cannot be measured",
                view.now_micros.saturating_sub(*at) / 1_000_000,
                PRICING_FRESH_MICROS / 1_000_000
            ));
        }
        Ok((*greeks, *mark))
    }

    /// **What one unit of an instrument is worth**, in US dollars, for the
    /// dollar limits: an option's delta-notional `|delta·S|` at fresh
    /// pricing, anything else its price.
    fn unit_worth(coin: &str, price: Num, view: &View) -> Result<Num, String> {
        if option_underlying(coin).is_none() {
            return Ok(price);
        }
        let (greeks, mark) = fresh(coin, view)?;
        Ok((greeks.delta * mark).abs())
    }

    /// **An amount's net delta, gamma per 1% and vega in US dollars**: an
    /// option's from its pricing, a perpetual's delta at the underlying's
    /// mark (`option-risk`'s figures).
    fn greek_dollars(coin: &str, amount: Num, view: &View) -> Result<[Num; 3], String> {
        if option_underlying(coin).is_some() {
            let (g, s) = fresh(coin, view)?;
            let percent = Num::new(1, 2);
            return Ok([
                amount * g.delta * s,
                amount * g.gamma * s * s * percent,
                amount * g.vega,
            ]);
        }
        let u = underlying(coin).unwrap_or(coin);
        let (s, at) = view
            .marks
            .get(u)
            .ok_or_else(|| format!("{u} has no mark to measure {coin}'s delta by"))?;
        if view.now_micros.saturating_sub(*at) > PRICING_FRESH_MICROS {
            return Err(format!(
                "{u}'s mark is too old to measure {coin}'s delta by"
            ));
        }
        Ok([amount * s, Num::ZERO, Num::ZERO])
    }

    /// **The greek check for one underlying** (`algo-pretrade-checks`, "An
    /// algo's option greeks stay within its limits per underlying"): the
    /// strategy's options and perpetual of the underlying, plus the order. A
    /// figure past its limit is refused only where the order takes it
    /// further from zero.
    fn check_greeks(
        coin: &str,
        side: Side,
        size: Num,
        strategy: &str,
        limits: &GreekLimits,
        view: &View,
    ) -> Result<(), String> {
        let u = underlying(coin).unwrap_or(coin);
        let mut before = [Num::ZERO; 3];
        for p in view
            .positions
            .iter()
            .filter(|p| underlying(&p.coin) == Some(u))
        {
            let held = greek_dollars(&p.coin, p.size, view)?;
            for i in 0..3 {
                before[i] += held[i];
            }
        }
        let added = greek_dollars(coin, signed(side, size), view)?;
        for (i, (name, limit)) in [
            ("delta_usd", limits.delta_usd),
            ("gamma_usd", limits.gamma_usd),
            ("vega_usd", limits.vega_usd),
        ]
        .into_iter()
        .enumerate()
        {
            let after = before[i] + added[i];
            if after.abs() > limit && after.abs() > before[i].abs() {
                return Err(format!(
                    "{strategy}'s {u} {name} would reach {}, above the {u} {name} limit of {limit}",
                    after.round_dp(2)
                ));
            }
        }
        Ok(())
    }

    /// **Whether the ledger's account can be trusted**, judged from the
    /// ledger's status report: its account stream connected, and its fills'
    /// history not stated lost. `Some(why)` where it cannot.
    pub fn ledger_untrusted(report: Option<&serde_json::Value>, alias: &str) -> Option<String> {
        if let Some(why) = ledger_untrusted_shared(report, alias) {
            return Some(why);
        }
        let account = &report?["accounts"][alias];
        if account["events"]["fills"]["reach"] == "lost" {
            return Some(format!("the ledger states {alias}'s fills lost"));
        }
        None
    }

    /// **Whether the ledger's view of a shared account can be trusted**
    /// (`add-exec-shared-accounts`): its status read, the account named in
    /// it, and its account stream connected. `Some(why)` where it cannot.
    ///
    /// **Its fills' reach is not asked.** The ledger states a history `lost`
    /// where the venue no longer serves fills as old as the account's
    /// positions, which is a statement about the past and, for a master
    /// traded by hand for years, a permanent one (found at the first
    /// deployment, 2026-12-04). A shared account's book is not rebuilt from
    /// history: galata-exec records the position at start and expects it
    /// plus every fill since, so a fill missed after that mismatches its
    /// coin, and a mismatched coin takes no new order.
    pub fn ledger_untrusted_shared(
        report: Option<&serde_json::Value>,
        alias: &str,
    ) -> Option<String> {
        let Some(report) = report else {
            return Some("the ledger's status cannot be read".into());
        };
        let account = &report["accounts"][alias];
        if account.is_null() {
            return Some(format!("the ledger's status names no {alias}"));
        }
        if account["stream_connected"] != true {
            return Some(format!("the ledger's stream of {alias} is not connected"));
        }
        None
    }

    /// An algo record's limits, where it states all three as decimal text.
    pub fn limits_of(record: &serde_json::Value) -> Option<Limits> {
        let l = &record["limits"];
        let n = |k: &str| l[k].as_str().and_then(|s| s.parse::<Num>().ok());
        Some(Limits {
            order_usd: n("order_usd")?,
            instrument_usd: n("instrument_usd")?,
            gross_usd: n("gross_usd")?,
        })
    }

    /// **A class's own figures** (`add-algo-params`): where stated, they take
    /// the place of the per-order and per-instrument limits for the coins of
    /// that class.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct ClassFigures {
        /// The most one order on a coin of the class may be worth.
        pub order_usd: Option<Num>,
        /// The most a position in one coin of the class may be worth.
        pub instrument_usd: Option<Num>,
    }

    /// **An algo's limits with its classes** (`add-algo-params`): the
    /// defaults, each class's figures, and the class of each coin its scope
    /// states one for.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct AlgoLimits {
        /// The defaults, and gross.
        pub defaults: Limits,
        /// Each class's own figures.
        pub classes: BTreeMap<String, ClassFigures>,
        /// Each coin's class, by the venue's coin name.
        pub class_of: BTreeMap<String, String>,
        /// **Each chain's class, by underlying** (`add-derive-algo-execution`):
        /// the class of every option the chain admits, where no entry names
        /// the option itself.
        pub chain_class: BTreeMap<String, String>,
        /// **Each underlying's greek limits** (`add-derive-algo-execution`),
        /// where all three are stated.
        pub greeks: BTreeMap<String, GreekLimits>,
    }

    impl AlgoLimits {
        /// The defaults alone, no class stated.
        pub fn flat(defaults: Limits) -> AlgoLimits {
            AlgoLimits {
                defaults,
                classes: BTreeMap::new(),
                class_of: BTreeMap::new(),
                chain_class: BTreeMap::new(),
                greeks: BTreeMap::new(),
            }
        }

        /// `coin`'s class: its own entry's, else its chain's.
        fn class_for(&self, coin: &str) -> Option<&String> {
            self.class_of
                .get(coin)
                .or_else(|| option_underlying(coin).and_then(|u| self.chain_class.get(u)))
        }

        /// The class whose own figures limit `coin`, where one does.
        pub fn figured_class(&self, coin: &str) -> Option<&str> {
            self.class_for(coin)
                .filter(|c| self.classes.contains_key(c.as_str()))
                .map(String::as_str)
        }

        /// **The limits in force for `coin`**: its class's figures where
        /// stated, else the defaults; gross always the algo's.
        pub fn for_coin(&self, coin: &str) -> Limits {
            let own = self
                .class_for(coin)
                .and_then(|c| self.classes.get(c))
                .copied()
                .unwrap_or_default();
            Limits {
                order_usd: own.order_usd.unwrap_or(self.defaults.order_usd),
                instrument_usd: own.instrument_usd.unwrap_or(self.defaults.instrument_usd),
                gross_usd: self.defaults.gross_usd,
            }
        }
    }

    /// **An algo record's limits with its classes**, where it states all three
    /// defaults as decimal text: `limits.classes` gives each class's figures,
    /// and each scope entry's `class` the class of its coin.
    pub fn algo_limits_of(record: &serde_json::Value) -> Option<AlgoLimits> {
        let defaults = limits_of(record)?;
        let n = |v: &serde_json::Value| v.as_str().and_then(|s| s.parse::<Num>().ok());
        let classes = record["limits"]["classes"]
            .as_object()
            .map(|all| {
                all.iter()
                    .map(|(class, f)| {
                        let figures = ClassFigures {
                            order_usd: n(&f["order_usd"]),
                            instrument_usd: n(&f["instrument_usd"]),
                        };
                        (class.clone(), figures)
                    })
                    .collect()
            })
            .unwrap_or_default();
        let class_of = record["scope"]
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|e| {
                        let ticker = e["ticker"].as_str()?;
                        let class = e["class"].as_str()?;
                        Some((coin(ticker, e["dex"].as_str()), class.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let chain_class = record["scope"]
            .as_array()
            .map(|entries| {
                entries
                    .iter()
                    .filter_map(|e| {
                        let chain = e["chain"].as_str()?;
                        let class = e["class"].as_str()?;
                        Some((chain.to_string(), class.to_string()))
                    })
                    .collect()
            })
            .unwrap_or_default();
        let greeks = record["limits"]["greeks"]
            .as_object()
            .map(|all| {
                all.iter()
                    .filter_map(|(u, f)| {
                        let figures = GreekLimits {
                            delta_usd: n(&f["delta_usd"])?,
                            gamma_usd: n(&f["gamma_usd"])?,
                            vega_usd: n(&f["vega_usd"])?,
                        };
                        Some((u.clone(), figures))
                    })
                    .collect()
            })
            .unwrap_or_default();
        Some(AlgoLimits {
            defaults,
            classes,
            class_of,
            chain_class,
            greeks,
        })
    }

    /// The coin a placement or amendment is for; `None` for a cancel.
    pub fn command_coin(command: &Command) -> Option<String> {
        match command {
            Command::Place(Place { ticker, dex, .. })
            | Command::Amend { ticker, dex, .. }
            | Command::PlaceTwap(crate::exec::PlaceTwap { ticker, dex, .. }) => {
                Some(coin(ticker.as_str(), dex.as_deref()))
            }
            _ => None,
        }
    }

    /// **[`check`] with an algo's class figures** (`add-algo-params`): the
    /// limits in force for the command's coin, and a refusal by a class's own
    /// figure naming the class.
    pub fn check_algo(
        command: &Command,
        strategy: &str,
        limits: Option<&AlgoLimits>,
        view: &View,
    ) -> Result<(), String> {
        let coin = command_coin(command);
        let in_force = limits.map(|l| coin.as_deref().map_or(l.defaults, |c| l.for_coin(c)));
        check(command, strategy, in_force.as_ref(), view).map_err(|why| {
            match limits
                .zip(coin.as_deref())
                .and_then(|(l, c)| l.figured_class(c))
            {
                Some(class) if why.contains("_usd limit") && !why.contains("gross_usd") => {
                    format!("{why}, set for {class}")
                }
                _ => why,
            }
        })?;
        let (Some(limits), Some(coin)) = (limits, coin) else {
            return Ok(());
        };
        let (side, size) = match command {
            Command::Place(p) => (p.side, p.size),
            Command::Amend { side, size, .. } => (*side, *size),
            _ => return Ok(()),
        };
        let Some(u) = underlying(&coin) else {
            return Ok(());
        };
        match limits.greeks.get(u) {
            Some(greeks) => check_greeks(&coin, side, size, strategy, greeks, view),
            // An option is never traded without its underlying's greek
            // limits; a perpetual of an underlying with none is limited by
            // its dollar figures alone.
            None if option_underlying(&coin).is_some() => Err(format!(
                "the algo states no greek limits for {u}: an option is traded only within them"
            )),
            None => Ok(()),
        }
    }

    /// The venue's coin name for galata's ticker on a dex.
    pub fn coin(ticker: &str, dex: Option<&str>) -> String {
        match dex {
            Some(dex) if !dex.is_empty() && !ticker.contains(':') => format!("{dex}:{ticker}"),
            _ => ticker.to_string(),
        }
    }

    fn signed(side: Side, size: Num) -> Num {
        match side {
            Side::Bid => size,
            Side::Ask => -size,
        }
    }

    /// **The gates** (`algo-pretrade-checks`, "Untrusted views stop new
    /// orders"): a placement or amendment on a coin mismatched, or while the
    /// account's history cannot be trusted or the window is not rebuilt. A
    /// cancel always passes.
    pub fn gates(command: &Command, view: &View) -> Result<(), String> {
        if !command.adds() {
            return Ok(());
        }
        if !view.rebuilt {
            return Err("the strategy window is not rebuilt since galata-exec started".into());
        }
        if let Some(why) = &view.untrusted {
            return Err(format!("the account's history cannot be trusted: {why}"));
        }
        let c = match command {
            Command::Place(p) => coin(p.ticker.as_str(), p.dex.as_deref()),
            Command::Amend { ticker, dex, .. } => coin(ticker.as_str(), dex.as_deref()),
            _ => return Ok(()),
        };
        if view.mismatched.contains(&c) {
            return Err(format!(
                "{c} is mismatched: its strategies do not sum to the venue's position"
            ));
        }
        if option_underlying(&c).is_some() {
            fresh(&c, view)?;
        }
        Ok(())
    }

    /// **Everything a command of `strategy` must pass**: the gates, its
    /// limits, reduce-only against its own position, and not crossing
    /// another strategy's resting order.
    pub fn check(
        command: &Command,
        strategy: &str,
        limits: Option<&Limits>,
        view: &View,
    ) -> Result<(), String> {
        gates(command, view)?;
        let (c, side, size, price, amended, reduce_only, tif) = match command {
            Command::Place(Place {
                ticker,
                dex,
                side,
                size,
                price,
                reduce_only,
                time_in_force,
                ..
            }) => (
                coin(ticker.as_str(), dex.as_deref()),
                *side,
                *size,
                *price,
                None,
                *reduce_only,
                *time_in_force,
            ),
            Command::Amend {
                cloid,
                ticker,
                dex,
                side,
                price,
                size,
                ..
            } => (
                coin(ticker.as_str(), dex.as_deref()),
                *side,
                *size,
                *price,
                Some(cloid.as_str()),
                false,
                TimeInForce::Gtc,
            ),
            _ => return Ok(()),
        };
        let limits =
            limits.ok_or("the algo states no limits: it is not enabled on a real account")?;
        let held = view
            .positions
            .iter()
            .find(|p| p.coin == c)
            .map(|p| p.size)
            .unwrap_or_default();

        if reduce_only {
            let opposite = !held.is_zero() && held.is_sign_positive() != (side == Side::Bid);
            if !opposite {
                return Err(format!(
                    "reduce-only: {strategy} holds {held} {c}, and this order would not reduce it"
                ));
            }
            if size > held.abs() {
                return Err(format!(
                    "reduce-only: {size} {c} exceeds {strategy}'s position of {}",
                    held.abs()
                ));
            }
        }

        // A unit's worth: an option's delta-notional, else its price.
        let unit = unit_worth(&c, price, view)?;
        let worth = size * unit;
        if worth > limits.order_usd {
            return Err(format!(
                "the order is worth {} USD, above the order_usd limit of {}",
                worth.round_dp(2),
                limits.order_usd
            ));
        }
        // The worst its position in the coin could reach: what it holds,
        // its own resting orders on this side, and this order.
        let resting: Num = view
            .open_orders
            .get(strategy)
            .into_iter()
            .flatten()
            .filter(|o| o.coin == c && o.side == side && Some(o.cloid.as_str()) != amended)
            .map(|o| o.remaining.unwrap_or_default())
            .sum();
        let worst = (held + signed(side, resting + size)).abs();
        let exposure = worst * unit;
        if exposure > limits.instrument_usd && worst > held.abs() {
            return Err(format!(
                "{strategy}'s {c} could reach {} USD, above the instrument_usd limit of {}",
                exposure.round_dp(2),
                limits.instrument_usd
            ));
        }
        let mut others = Num::ZERO;
        for p in view.positions.iter().filter(|p| p.coin != c) {
            others += p.size.abs() * unit_worth(&p.coin, p.entry_price, view)?;
        }
        let gross = others + exposure;
        if gross > limits.gross_usd && worst > held.abs() {
            return Err(format!(
                "{strategy}'s positions could reach {} USD, above the gross_usd limit of {}",
                gross.round_dp(2),
                limits.gross_usd
            ));
        }

        if tif != TimeInForce::Alo {
            for (other, orders) in &view.open_orders {
                if other == strategy {
                    continue;
                }
                let crosses = orders.iter().any(|o| {
                    o.coin == c
                        && o.side != side
                        && o.price.is_some_and(|p| match side {
                            Side::Bid => price >= p,
                            Side::Ask => price <= p,
                        })
                });
                if crosses {
                    return Err(format!(
                        "it would cross {other}'s resting order on {c}: an algo never trades \
                         against another on one account"
                    ));
                }
            }
        }
        Ok(())
    }

    /// **A client's limits on a shared account**, in US dollars
    /// (`shared-account-orders`). Each is stated or missing; while one is
    /// missing, the client's placements and amendments are refused.
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
    pub struct ClientLimits {
        /// The most one order may be worth.
        pub order_usd: Option<Num>,
        /// The most the account's position in one instrument may be worth
        /// after an order of the client's.
        pub instrument_usd: Option<Num>,
        /// **The most one TWAP may be worth** at the mid it was valued at
        /// (`twap-orders`). Missing, the client places no TWAP, and its other
        /// orders are taken as before.
        pub twap_usd: Option<Num>,
    }

    /// **What a shared account looks like to a client's command.** The
    /// position is the account's own, whoever opened it: a client's order is
    /// sized against what the account holds, not against a strategy.
    #[derive(Debug, Clone, Default, PartialEq, Eq)]
    pub struct ClientView {
        /// The account's position in each coin, signed, as the venue states
        /// it. A coin left out is flat.
        pub positions: BTreeMap<String, Num>,
        /// The client's own resting orders.
        pub open_orders: Vec<OpenOrder>,
        /// Coins whose fills do not sum to the venue's position.
        pub mismatched: Vec<String>,
        /// Whether galata-exec has recorded the account's positions since it
        /// started.
        pub baseline: bool,
        /// Why the account's history cannot be trusted, where it cannot.
        pub untrusted: Option<String>,
        /// Whether the account is halted.
        pub halted: bool,
        /// Whether galata-exec's heartbeat is stale.
        pub exec_stale: bool,
    }

    /// **The gates of a client's command** (`shared-account-orders`,
    /// "Untrusted views stop new client orders"). A cancel always passes.
    pub fn client_gates(command: &Command, view: &ClientView) -> Result<(), String> {
        if !command.adds() {
            return Ok(());
        }
        if view.halted {
            return Err("the account is halted: cancels alone are taken".into());
        }
        if view.exec_stale {
            return Err("galata-exec is not running: its heartbeat is stale".into());
        }
        if !view.baseline {
            return Err(
                "galata-exec has not recorded the account's positions since it started".into(),
            );
        }
        if let Some(why) = &view.untrusted {
            return Err(format!("the account's history cannot be trusted: {why}"));
        }
        if let Some(c) = command_coin(command)
            && view.mismatched.contains(&c)
        {
            return Err(format!(
                "{c} is mismatched: the account's fills do not sum to the venue's position"
            ));
        }
        Ok(())
    }

    /// **What a trigger-bearing placement must be** (`protective-orders`,
    /// design D3), whoever reads it: one of two shapes, and nothing between.
    ///
    /// - On a held position: no size of its own (zero, which the venue reads
    ///   as the whole position at the trigger), reduce-only, resting until
    ///   cancelled, and no trigger prices attached.
    /// - Carried by an entry: at least one of the two prices, each on its
    ///   side of the entry's limit price, and the entry not reduce-only.
    pub fn trigger_shape(place: &Place) -> Result<(), String> {
        match (&place.trigger, &place.attached) {
            (None, None) => Ok(()),
            (Some(_), Some(_)) => Err(
                "protective: a trigger on a position carries no take-profit or stop-loss of its own"
                    .into(),
            ),
            (Some(trigger), None) => {
                if trigger.price <= Num::ZERO {
                    return Err("protective: the trigger price is above zero".into());
                }
                if !place.size.is_zero() {
                    return Err(
                        "protective: a trigger on a position states no size: it covers the whole position"
                            .into(),
                    );
                }
                if !place.reduce_only || !place.venue_reduce_only {
                    return Err("protective: a trigger on a position is reduce-only".into());
                }
                if place.time_in_force != TimeInForce::Gtc {
                    return Err("protective: a trigger rests until cancelled".into());
                }
                if place.price != trigger.price {
                    return Err("protective: a trigger's price is its trigger price".into());
                }
                Ok(())
            }
            (None, Some(attached)) => {
                if attached.take_profit.is_none() && attached.stop_loss.is_none() {
                    return Err("protective: an entry carries a take-profit, a stop-loss or both".into());
                }
                if place.reduce_only || place.venue_reduce_only {
                    return Err(
                        "protective: a reduce-only order opens nothing to protect: it carries no take-profit or stop-loss"
                            .into(),
                    );
                }
                let long = place.side == Side::Bid;
                if let Some(price) = attached.take_profit {
                    trigger_side(TriggerKind::TakeProfit, long, price, place.price, "the entry's price")?;
                }
                if let Some(price) = attached.stop_loss {
                    trigger_side(TriggerKind::StopLoss, long, price, place.price, "the entry's price")?;
                }
                Ok(())
            }
        }
    }

    /// **Which side of the reference a trigger price must be on**: a
    /// take-profit on the profitable side, a stop-loss on the losing side.
    /// `long` is the position it closes, or the one its entry opens;
    /// `reference` is the newest mid for a held position, the entry's limit
    /// price for one an entry carries, and `called` says which.
    pub fn trigger_side(
        kind: TriggerKind,
        long: bool,
        price: Num,
        reference: Num,
        called: &str,
    ) -> Result<(), String> {
        if price <= Num::ZERO {
            return Err("protective: the trigger price is above zero".into());
        }
        // Above the reference: a long's profit, a short's loss.
        let above = matches!(
            (kind, long),
            (TriggerKind::TakeProfit, true) | (TriggerKind::StopLoss, false)
        );
        let ok = if above {
            price > reference
        } else {
            price < reference
        };
        if ok {
            return Ok(());
        }
        let name = match kind {
            TriggerKind::TakeProfit => "take-profit",
            TriggerKind::StopLoss => "stop-loss",
        };
        Err(format!(
            "protective: a {name} on a {} position must be {} {called} of {}, and {} is not",
            if long { "long" } else { "short" },
            if above { "above" } else { "below" },
            reference.normalize(),
            price.normalize()
        ))
    }

    /// Whether the account holds a position in `c` that an order on `side`
    /// would close: what a trigger on a held position needs.
    fn closes(view: &ClientView, c: &str, side: Side) -> Result<(), String> {
        let held = view.positions.get(c).copied().unwrap_or_default();
        if held.is_zero() {
            return Err(format!(
                "protective: the account holds no {c}: there is no position to protect"
            ));
        }
        if held.is_sign_positive() == (side == Side::Bid) {
            return Err(format!(
                "protective: the account holds {held} {c}, and an order on this side would not close it"
            ));
        }
        Ok(())
    }

    /// **The venue's bounds on a TWAP's length**, in minutes (`twap-orders`, "A
    /// TWAP's length is within the venue's bounds"): Hyperliquid's, to be
    /// confirmed on testnet (task 1.1).
    pub const TWAP_MINUTES: std::ops::RangeInclusive<u32> = 5..=1440;

    /// **What a TWAP must pass besides the gates** (`twap-orders`): its length
    /// within the venue's bounds; reduce-only against the account's position;
    /// otherwise its whole size at its mid within `twap_usd`, and the account's
    /// position, with the client's resting orders and running TWAPs on its
    /// side, within `instrument_usd`. The order limit does not apply.
    fn check_twap(
        t: &crate::exec::PlaceTwap,
        limits: &ClientLimits,
        view: &ClientView,
    ) -> Result<(), String> {
        if !TWAP_MINUTES.contains(&t.minutes) {
            return Err(format!(
                "twap: {} minutes is outside the venue's bounds of {} to {} minutes",
                t.minutes,
                TWAP_MINUTES.start(),
                TWAP_MINUTES.end()
            ));
        }
        if t.size <= Num::ZERO {
            return Err("twap: its size is above zero".into());
        }
        if t.mid <= Num::ZERO {
            return Err("twap: no mid was stated for it".into());
        }
        let c = coin(t.ticker.as_str(), t.dex.as_deref());
        let held = view.positions.get(&c).copied().unwrap_or_default();
        let instrument_usd = limits
            .instrument_usd
            .ok_or("the client states no instrument_usd limit: it places no order")?;
        limits
            .order_usd
            .ok_or("the client states no order_usd limit: it places no order")?;
        if t.venue_reduce_only {
            if held.is_zero() {
                return Err(format!(
                    "reduce-only: the account holds no {c}: there is no position to reduce"
                ));
            }
            if held.is_sign_positive() == (t.side == Side::Bid) {
                return Err(format!(
                    "reduce-only: the account holds {held} {c}, and this TWAP would not reduce it"
                ));
            }
            if t.size > held.abs() {
                return Err(format!(
                    "reduce-only: {} {c} exceeds the account's position of {}",
                    t.size,
                    held.abs()
                ));
            }
            return Ok(());
        }
        let twap_usd = limits
            .twap_usd
            .ok_or("the client states no twap_usd limit: it places no TWAP")?;
        let worth = t.size * t.mid;
        if worth > twap_usd {
            return Err(format!(
                "the TWAP is worth {} USD at the mid, above the twap_usd limit of {twap_usd}",
                worth.round_dp(2)
            ));
        }
        let resting: Num = view
            .open_orders
            .iter()
            .filter(|o| o.coin == c && o.side == t.side)
            .map(|o| o.remaining.unwrap_or_default())
            .sum();
        let worst = (held + signed(t.side, resting + t.size)).abs();
        let exposure = worst * t.mid;
        if exposure > instrument_usd && worst > held.abs() {
            return Err(format!(
                "the account's {c} could reach {} USD, above the instrument_usd limit of \
                 {instrument_usd}",
                exposure.round_dp(2)
            ));
        }
        Ok(())
    }

    /// **Everything a client's command on a shared account must pass**
    /// (`shared-account-orders`): the gates, its limits each stated, and
    /// either reduce-only against the account's position or the order and
    /// instrument limits. The same at galata-markets and again at
    /// galata-exec. No crossing check: galata does not know the orders placed
    /// by hand, and the venue prevents a self-trade.
    pub fn check_client(
        command: &Command,
        limits: &ClientLimits,
        view: &ClientView,
    ) -> Result<(), String> {
        if let Some(amend) = command.as_amend() {
            return check_client(&amend, limits, view);
        }
        client_gates(command, view)?;
        if let Command::PlaceTwap(t) = command {
            return check_twap(t, limits, view);
        }
        // A trigger can only make the position smaller, so it is held to its
        // own shape and to there being a position to close, and to no limit
        // (`protective-orders`).
        match command {
            Command::Place(p) if p.bears_trigger() => {
                trigger_shape(p)?;
                if p.trigger.is_some() {
                    return closes(view, &coin(p.ticker.as_str(), p.dex.as_deref()), p.side);
                }
                // An entry carrying trigger prices is a limit order still: on.
            }
            Command::Amend {
                trigger: Some(_),
                ticker,
                dex,
                side,
                size,
                venue_reduce_only,
                ..
            } => {
                if !size.is_zero() || !*venue_reduce_only {
                    return Err(
                        "protective: an amended trigger keeps no size of its own and stays reduce-only"
                            .into(),
                    );
                }
                return closes(view, &coin(ticker.as_str(), dex.as_deref()), *side);
            }
            _ => {}
        }
        let (c, side, size, price, amended, reduce_only) = match command {
            Command::Place(Place {
                ticker,
                dex,
                side,
                size,
                price,
                reduce_only,
                ..
            }) => (
                coin(ticker.as_str(), dex.as_deref()),
                *side,
                *size,
                *price,
                None,
                *reduce_only,
            ),
            Command::Amend {
                cloid,
                ticker,
                dex,
                side,
                price,
                size,
                venue_reduce_only,
                ..
            } => (
                coin(ticker.as_str(), dex.as_deref()),
                *side,
                *size,
                *price,
                Some(cloid.as_str()),
                *venue_reduce_only,
            ),
            _ => return Ok(()),
        };
        let order_usd = limits
            .order_usd
            .ok_or("the client states no order_usd limit: it places no order")?;
        let instrument_usd = limits
            .instrument_usd
            .ok_or("the client states no instrument_usd limit: it places no order")?;
        let held = view.positions.get(&c).copied().unwrap_or_default();

        // Reduce-only is the account's, and the venue enforces it as well:
        // a position larger than the limits can always be closed.
        if reduce_only {
            if held.is_zero() {
                return Err(format!(
                    "reduce-only: the account holds no {c}: there is no position to reduce"
                ));
            }
            if held.is_sign_positive() == (side == Side::Bid) {
                return Err(format!(
                    "reduce-only: the account holds {held} {c}, and this order would not reduce it"
                ));
            }
            if size > held.abs() {
                return Err(format!(
                    "reduce-only: {size} {c} exceeds the account's position of {}",
                    held.abs()
                ));
            }
            return Ok(());
        }

        let worth = size * price;
        if worth > order_usd {
            return Err(format!(
                "the order is worth {} USD, above the order_usd limit of {order_usd}",
                worth.round_dp(2)
            ));
        }
        // The worst the account's position in the coin could reach: what it
        // holds, the client's own resting orders on this side, and this order.
        let resting: Num = view
            .open_orders
            .iter()
            .filter(|o| o.coin == c && o.side == side && Some(o.cloid.as_str()) != amended)
            .map(|o| o.remaining.unwrap_or_default())
            .sum();
        let worst = (held + signed(side, resting + size)).abs();
        let exposure = worst * price;
        if exposure > instrument_usd && worst > held.abs() {
            return Err(format!(
                "the account's {c} could reach {} USD, above the instrument_usd limit of \
                 {instrument_usd}",
                exposure.round_dp(2)
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn place() -> Message {
        Message {
            schema: SCHEMA,
            venue: Venue::new("hyperliquid").unwrap(),
            alias: Account::new("acct_s1").unwrap(),
            algo: "a1".into(),
            client: None,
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
                venue_reduce_only: false,
                trigger: None,
                attached: None,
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
            "acct_s1:place:0x67610007000000010000000000000029"
        );
    }

    /// An algo's command exactly as the stream stored it before the message
    /// could name a client: `SCHEMA` is unchanged, so it must still read.
    const STORED_BEFORE: &str = r#"{"schema":1,"venue":"hyperliquid","alias":"acct_s1","algo":"a1","strategy":"s1","received_micros":7,"command":"place","cloid":"0x67610007000000010000000000000029","ticker":"BTC","side":"bid","size":"0.001","price":"90000","time_in_force":"alo","reduce_only":false}"#;

    #[test]
    fn an_algo_command_stored_before_the_client_field_reads_and_writes_as_it_was() {
        let read: Message = serde_json::from_str(STORED_BEFORE).unwrap();
        assert_eq!(read, place());
        assert_eq!(read.client, None);
        assert_eq!(read.schema, 1);
        // Byte for byte: an algo's command gains nothing on the stream.
        assert_eq!(serde_json::to_string(&read).unwrap(), STORED_BEFORE);
        assert_eq!(serde_json::to_string(&place()).unwrap(), STORED_BEFORE);
    }

    /// A stop on a held position, as a client's command carries it.
    fn stop() -> Message {
        let mut m = place();
        m.algo = String::new();
        m.client = Some("mcp".into());
        let Command::Place(p) = &mut m.command else {
            unreachable!()
        };
        p.side = Side::Ask;
        p.size = Num::from_str("0").unwrap();
        p.price = Num::from_str("80000").unwrap();
        p.time_in_force = TimeInForce::Gtc;
        p.reduce_only = true;
        p.venue_reduce_only = true;
        p.trigger = Some(Trigger {
            kind: TriggerKind::StopLoss,
            price: Num::from_str("80000").unwrap(),
        });
        m.schema = m.command.schema();
        m
    }

    /// An entry carrying both trigger prices.
    fn entry_with_both() -> Message {
        let mut m = place();
        m.algo = String::new();
        m.client = Some("mcp".into());
        let Command::Place(p) = &mut m.command else {
            unreachable!()
        };
        p.attached = Some(Attached {
            take_profit: Some(Num::from_str("99000").unwrap()),
            stop_loss: Some(Num::from_str("85000").unwrap()),
        });
        m.schema = m.command.schema();
        m
    }

    /// Schemas 2, 3 and 4 exactly as the deployed build writes them. A
    /// change to any of these bytes changes what a stored message or a
    /// rollback candidate reads, so it needs a schema of its own.
    const STORED_SCHEMAS: [&str; 6] = [
        r#"{"schema":2,"venue":"hyperliquid","alias":"acct_s1","algo":"","client":"mcp","strategy":"s1","received_micros":7,"command":"place","cloid":"0x67610007000000010000000000000029","ticker":"BTC","side":"ask","size":"0","price":"80000","time_in_force":"gtc","reduce_only":true,"venue_reduce_only":true,"trigger":{"kind":"stop_loss","price":"80000"}}"#,
        r#"{"schema":2,"venue":"hyperliquid","alias":"acct_s1","algo":"","client":"mcp","strategy":"s1","received_micros":7,"command":"place","cloid":"0x67610007000000010000000000000029","ticker":"BTC","side":"bid","size":"0.001","price":"90000","time_in_force":"alo","reduce_only":false,"attached":{"take_profit":"99000","stop_loss":"85000"}}"#,
        r#"{"schema":3,"venue":"hyperliquid","alias":"acct","algo":"","client":"mcp","strategy":"s1","received_micros":7,"command":"place_twap","cloid":"0x67610007000000010000000000000031","ticker":"BTC","side":"bid","size":"2","minutes":60,"mid":"100000"}"#,
        r#"{"schema":3,"venue":"hyperliquid","alias":"acct","algo":"","client":"mcp","strategy":"s1","received_micros":7,"command":"cancel_twap","cloid":"0x67610007000000010000000000000031","ticker":"BTC"}"#,
        r#"{"schema":4,"venue":"hyperliquid","alias":"acct","algo":"","client":"telegram","strategy":"s1","received_micros":7,"command":"cancel_oid","oid":"9100","of":"venue","login":"owner@example.com","ticker":"BTC"}"#,
        r#"{"schema":4,"venue":"hyperliquid","alias":"acct","algo":"","client":"telegram","strategy":"s1","received_micros":7,"command":"amend_oid","oid":"9101","cloid":"0x67630001000000000000000000000009","of":"mcp","ticker":"BTC","dex":"xyz","side":"ask","price":"101","size":"1"}"#,
    ];

    #[test]
    fn schemas_two_to_four_read_and_write_byte_for_byte() {
        let built = [
            stop(),
            entry_with_both(),
            twap(),
            twap_cancel(),
            owner_cancel(),
            owner_amend(),
        ];
        for (stored, built) in STORED_SCHEMAS.iter().zip(built) {
            let read: Message = serde_json::from_str(stored).unwrap();
            assert!(read.schema_read().is_ok(), "{stored}");
            assert_eq!(read, built, "{stored}");
            assert_eq!(&serde_json::to_string(&read).unwrap(), stored);
        }
        // A number no reader knows yet is refused, naming the ones it does.
        let mut unknown = place();
        unknown.schema = 5;
        assert_eq!(
            unknown.schema_read().unwrap_err(),
            "schema 5 is not one this reader knows (1, 2, 3, 4)"
        );
    }

    #[test]
    fn each_trigger_shape_round_trips_under_its_own_schema() {
        for (m, expect) in [
            (stop(), r#""trigger":{"kind":"stop_loss","price":"80000"}"#),
            (
                entry_with_both(),
                r#""attached":{"take_profit":"99000","stop_loss":"85000"}"#,
            ),
        ] {
            assert_eq!(m.schema, SCHEMA_TRIGGER);
            let text = serde_json::to_string(&m).unwrap();
            assert!(text.contains(expect), "{text}");
            assert!(text.contains(r#""schema":2"#), "{text}");
            let read: Message = serde_json::from_str(&text).unwrap();
            assert_eq!(read, m);
            assert_eq!(read.schema_read(), Ok(()));
        }
        // One price alone is left as one: the other is not written.
        let mut one = entry_with_both();
        let Command::Place(p) = &mut one.command else {
            unreachable!()
        };
        p.attached.as_mut().unwrap().take_profit = None;
        let text = serde_json::to_string(&one).unwrap();
        assert!(
            text.contains(r#""attached":{"stop_loss":"85000"}"#),
            "{text}"
        );
        // And a placement with neither is written as it always was.
        let plain = serde_json::to_string(&place()).unwrap();
        assert!(!plain.contains("trigger") && !plain.contains("attached"));
        assert_eq!(place().command.schema(), SCHEMA);
        assert_eq!(place().schema_read(), Ok(()));
    }

    /// `Place` and its message as they were before triggers: no trigger
    /// field, unknown fields ignored, and the one schema it knew.
    mod before_triggers {
        use super::super::{Account, Num, Side, Ticker, TimeInForce, Venue};
        use serde::Deserialize;

        #[derive(Debug, Deserialize)]
        pub struct Place {
            pub cloid: String,
            pub ticker: Ticker,
            pub side: Side,
            pub size: Num,
            pub price: Num,
            pub time_in_force: TimeInForce,
            pub reduce_only: bool,
        }

        #[derive(Debug, Deserialize)]
        #[serde(tag = "command", rename_all = "snake_case")]
        pub enum Command {
            Place(Place),
        }

        #[derive(Debug, Deserialize)]
        pub struct Message {
            pub schema: u32,
            pub venue: Venue,
            pub alias: Account,
            #[serde(flatten)]
            pub command: Command,
        }

        /// What every reader did, and does: a schema it does not know is not
        /// read.
        pub fn admit(text: &str) -> Result<Place, String> {
            let m: Message = serde_json::from_str(text).map_err(|e| e.to_string())?;
            if m.schema != 1 {
                return Err(format!("schema {} is not 1", m.schema));
            }
            let _ = (&m.venue, &m.alias);
            let Command::Place(place) = m.command;
            Ok(place)
        }
    }

    #[test]
    fn a_reader_from_before_triggers_refuses_one_and_never_reads_a_limit_order() {
        for m in [stop(), entry_with_both()] {
            let text = serde_json::to_string(&m).unwrap();
            let refusal = before_triggers::admit(&text).unwrap_err();
            assert!(refusal.contains("schema 2"), "{refusal}");
            // Why the number is what protects: under the old schema the same
            // command reads there as a plain limit order, its trigger gone.
            let mislabelled = text.replace(r#""schema":2"#, r#""schema":1"#);
            let misread = before_triggers::admit(&mislabelled).unwrap();
            assert_eq!(misread.cloid, "0x67610007000000010000000000000029");
            let _ = (
                &misread.ticker,
                misread.side,
                &misread.size,
                &misread.price,
                misread.time_in_force,
                misread.reduce_only,
            );
        }
        // A plain placement still reads there, as it always did.
        assert!(before_triggers::admit(STORED_BEFORE).is_ok());
    }

    #[test]
    fn a_schema_that_does_not_match_its_command_is_refused() {
        // A trigger written under the plain schema: what an old reader would
        // have signed as a limit order.
        let mut mislabelled = stop();
        mislabelled.schema = SCHEMA;
        assert!(
            mislabelled
                .schema_read()
                .unwrap_err()
                .contains("written under 2")
        );
        // A plain command under the trigger schema: nothing here writes one.
        let mut plain = place();
        plain.schema = SCHEMA_TRIGGER;
        assert!(plain.schema_read().unwrap_err().contains("written under 1"));
        // And a number nobody knows.
        let mut unknown = place();
        unknown.schema = 4;
        assert!(unknown.schema_read().unwrap_err().contains("schema 4"));
    }

    fn twap() -> Message {
        Message {
            schema: SCHEMA_TWAP,
            venue: Venue::new("hyperliquid").unwrap(),
            alias: Account::new("acct").unwrap(),
            algo: String::new(),
            client: Some("mcp".into()),
            strategy: "s1".into(),
            received_micros: 7,
            command: Command::PlaceTwap(PlaceTwap {
                cloid: "0x67610007000000010000000000000031".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side: Side::Bid,
                size: Num::from_str("2").unwrap(),
                minutes: 60,
                mid: Num::from_str("100000").unwrap(),
                venue_reduce_only: false,
            }),
        }
    }

    fn twap_cancel() -> Message {
        Message {
            command: Command::CancelTwap {
                cloid: "0x67610007000000010000000000000031".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            },
            ..twap()
        }
    }

    fn owner_cancel() -> Message {
        Message {
            schema: SCHEMA_OWNER,
            algo: String::new(),
            client: Some("telegram".into()),
            command: Command::CancelOid {
                oid: "9100".into(),
                cloid: None,
                of: PLACED_ON_THE_VENUE.into(),
                login: Some("owner@example.com".into()),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            },
            ..twap()
        }
    }

    fn owner_amend() -> Message {
        Message {
            schema: SCHEMA_OWNER,
            command: Command::AmendOid {
                oid: "9101".into(),
                cloid: Some("0x67630001000000000000000000000009".into()),
                of: "mcp".into(),
                login: None,
                ticker: Ticker::new("BTC").unwrap(),
                dex: Some("xyz".into()),
                side: Side::Ask,
                price: Num::from_str("101").unwrap(),
                size: Num::from_str("1").unwrap(),
                venue_reduce_only: false,
                trigger: None,
            },
            ..owner_cancel()
        }
    }

    #[test]
    fn an_owners_action_round_trips_under_its_own_schema_named_by_the_venues_id() {
        for (m, tag, verb, oid) in [
            (owner_cancel(), "cancel_oid", "cancel-oid", "9100"),
            (owner_amend(), "amend_oid", "amend-oid", "9101"),
        ] {
            assert_eq!(m.command.schema(), SCHEMA_OWNER);
            let text = serde_json::to_string(&m).unwrap();
            assert!(text.contains(&format!(r#""command":"{tag}""#)), "{text}");
            let read: Message = serde_json::from_str(&text).unwrap();
            assert_eq!(read, m);
            assert_eq!(read.schema_read(), Ok(()));
            assert_eq!(m.message_id(), format!("acct:{verb}:{oid}"));
            // It names no order by galata's client id: a client's own-order
            // check never reads one.
            assert_eq!(m.command.cloid(), None);
            assert_eq!(m.command.oid(), Some(oid));
        }
        assert!(!owner_cancel().command.adds());
        assert!(owner_amend().command.adds());
        // Under any other schema, refused.
        let mut wrong = owner_cancel();
        wrong.schema = SCHEMA;
        assert!(wrong.schema_read().unwrap_err().contains("written under 4"));
    }

    #[test]
    fn an_owners_amendment_is_checked_as_the_amendment_it_is() {
        let m = owner_amend();
        let Some(Command::Amend {
            cloid, price, dex, ..
        }) = m.command.as_amend()
        else {
            panic!("an amendment");
        };
        assert_eq!(cloid, "0x67630001000000000000000000000009");
        assert_eq!(price, Num::from_str("101").unwrap());
        assert_eq!(dex.as_deref(), Some("xyz"));
        assert_eq!(owner_cancel().command.as_amend(), None);
        // A halted account refuses it, as it does any amendment.
        let view = checks::ClientView {
            halted: true,
            ..Default::default()
        };
        let limits = checks::ClientLimits::default();
        let why = checks::check_client(&m.command, &limits, &view).unwrap_err();
        assert!(why.contains("halted"), "{why}");
        assert!(checks::check_client(&owner_cancel().command, &limits, &view).is_ok());
    }

    #[test]
    fn a_twap_and_its_cancel_round_trip_under_their_own_schema() {
        for (m, tag, verb) in [
            (twap(), "place_twap", "place-twap"),
            (twap_cancel(), "cancel_twap", "cancel-twap"),
        ] {
            assert_eq!(m.command.schema(), SCHEMA_TWAP);
            let text = serde_json::to_string(&m).unwrap();
            assert!(text.contains(&format!(r#""command":"{tag}""#)), "{text}");
            assert!(text.contains(r#""schema":3"#), "{text}");
            assert!(!text.contains("price"), "a TWAP states no price: {text}");
            let read: Message = serde_json::from_str(&text).unwrap();
            assert_eq!(read, m);
            assert_eq!(read.schema_read(), Ok(()));
            assert_eq!(
                m.message_id(),
                format!("acct:{verb}:0x67610007000000010000000000000031")
            );
        }
        let text = serde_json::to_string(&twap()).unwrap();
        assert!(text.contains(r#""minutes":60"#), "{text}");
        assert!(!text.contains("venue_reduce_only"), "{text}");
        assert!(twap().command.adds());
        assert!(!twap_cancel().command.adds());
    }

    fn record() -> TwapRecord {
        TwapRecord {
            venue: Venue::new("hyperliquid").unwrap(),
            alias: Account::new("acct").unwrap(),
            twap_id: 4321,
            client: "mcp".into(),
            cloid: "0x67610007000000010000000000000031".into(),
            strategy: "basis-carry".into(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            recorded_micros: 9,
        }
    }

    #[test]
    fn a_twap_record_round_trips_under_its_key() {
        let r = record();
        assert_eq!(r.key(), "hyperliquid.acct.4321");
        let text = serde_json::to_string(&r).unwrap();
        let back: TwapRecord = serde_json::from_str(&text).unwrap();
        assert_eq!(back, r);
        assert!(!text.contains("dex"), "{text}");
    }

    #[test]
    fn a_twap_record_holds_no_size_or_price() {
        let mut r = record();
        r.dex = Some("xyz".into());
        let fields: Vec<String> = serde_json::to_value(&r)
            .unwrap()
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect();
        for word in ["size", "price", "px", "sz", "usd", "minutes"] {
            assert!(
                fields.iter().all(|f| !f.contains(word)),
                "{word} in {fields:?}"
            );
        }
    }

    #[test]
    fn a_reader_from_before_twaps_refuses_one() {
        for m in [twap(), twap_cancel()] {
            let text = serde_json::to_string(&m).unwrap();
            // Refused by its unknown tag or its unknown schema, whichever the
            // reader meets first.
            let refusal = before_triggers::admit(&text).unwrap_err();
            assert!(
                refusal.contains("schema 3") || refusal.contains("unknown variant"),
                "{refusal}"
            );
            // Even under the old schema its tag is one the old reader does
            // not know: it is never read as a limit order.
            let mislabelled = text.replace(r#""schema":3"#, r#""schema":1"#);
            assert!(before_triggers::admit(&mislabelled).is_err());
        }
    }

    #[test]
    fn a_twap_under_another_schema_is_refused() {
        let mut m = twap();
        m.schema = SCHEMA;
        assert!(m.schema_read().unwrap_err().contains("written under 3"));
        let mut plain = place();
        plain.schema = SCHEMA_TWAP;
        assert!(plain.schema_read().unwrap_err().contains("written under 1"));
    }

    #[test]
    fn an_amendment_stored_before_the_flag_reads_and_writes_as_it_was() {
        let stored = r#"{"schema":1,"venue":"hyperliquid","alias":"acct_s1","algo":"a1","strategy":"s1","received_micros":7,"command":"amend","cloid":"0x67610007000000010000000000000029","ticker":"BTC","side":"bid","price":"90000","size":"0.001"}"#;
        let read: Message = serde_json::from_str(stored).unwrap();
        assert!(matches!(
            read.command,
            Command::Amend {
                venue_reduce_only: false,
                trigger: None,
                ..
            }
        ));
        assert_eq!(serde_json::to_string(&read).unwrap(), stored);
    }

    #[test]
    fn a_clients_command_names_the_client_and_the_venue_flag() {
        let mut m = place();
        m.algo = String::new();
        m.client = Some("mcp".into());
        let Command::Place(p) = &mut m.command else {
            unreachable!()
        };
        p.cloid = "0x67630001d08b5822836dbc79c3582dbb".into();
        p.reduce_only = true;
        p.venue_reduce_only = true;
        let json = serde_json::to_value(&m).unwrap();
        assert_eq!(json["client"], "mcp");
        assert_eq!(json["venue_reduce_only"], true);
        assert_eq!(json["schema"], 1);
        let back: Message = serde_json::from_value(json).unwrap();
        assert_eq!(back, m);
        assert_eq!(
            m.message_id(),
            "acct_s1:place:0x67630001d08b5822836dbc79c3582dbb"
        );
    }

    mod checks_tests {
        use super::super::checks::{Limits, View, check};
        use super::super::window::{OpenOrder, StrategyPosition};
        use super::super::*;
        use std::collections::BTreeMap;
        use std::str::FromStr;

        fn n(s: &str) -> Num {
            Num::from_str(s).unwrap()
        }

        fn limits() -> Limits {
            Limits {
                order_usd: n("1000"),
                instrument_usd: n("5000"),
                gross_usd: n("8000"),
            }
        }

        fn view(held: &str) -> View {
            View {
                positions: vec![StrategyPosition {
                    coin: "BTC".into(),
                    size: n(held),
                    entry_price: n("100"),
                }],
                rebuilt: true,
                ..View::default()
            }
        }

        fn order(side: Side, size: &str, price: &str, tif: TimeInForce, reduce: bool) -> Command {
            Command::Place(Place {
                cloid: "0xa".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                size: n(size),
                price: n(price),
                time_in_force: tif,
                reduce_only: reduce,
                venue_reduce_only: false,
                trigger: None,
                attached: None,
            })
        }

        #[test]
        fn the_three_limits_each_refuse_naming_themselves() {
            let gtc = TimeInForce::Gtc;
            let e = check(
                &order(Side::Bid, "11", "100", gtc, false),
                "s1",
                Some(&limits()),
                &view("0"),
            )
            .unwrap_err();
            assert!(e.contains("order_usd"), "{e}");
            // Holding 48 at 100: buying 5 more would make 5,300.
            let e = check(
                &order(Side::Bid, "5", "100", gtc, false),
                "s1",
                Some(&limits()),
                &view("48"),
            )
            .unwrap_err();
            assert!(e.contains("instrument_usd"), "{e}");
            // Selling to reduce is never refused for exposure.
            assert!(
                check(
                    &order(Side::Ask, "5", "100", gtc, false),
                    "s1",
                    Some(&limits()),
                    &view("48")
                )
                .is_ok()
            );
            let mut v = view("40");
            v.positions.push(StrategyPosition {
                coin: "ETH".into(),
                size: n("10"),
                entry_price: n("400"),
            });
            let e = check(
                &order(Side::Bid, "1", "100", gtc, false),
                "s1",
                Some(&limits()),
                &v,
            )
            .unwrap_err();
            assert!(e.contains("gross_usd"), "{e}");
            assert!(
                check(
                    &order(Side::Bid, "1", "100", gtc, false),
                    "s1",
                    None,
                    &view("0")
                )
                .is_err()
            );
        }

        #[test]
        fn a_class_figure_limits_its_coins_and_names_the_class() {
            use super::super::checks::{algo_limits_of, check_algo};
            let gtc = TimeInForce::Gtc;
            let record = serde_json::json!({
                "limits": {
                    "order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000",
                    "classes": {"commodities": {"instrument_usd": "4000"}}
                },
                "scope": [
                    {"venue": "hyperliquid", "ticker": "BTC", "class": "commodities"},
                    {"venue": "hyperliquid", "ticker": "ETH"}
                ]
            });
            let limits = algo_limits_of(&record).unwrap();
            assert_eq!(limits.for_coin("BTC").instrument_usd, n("4000"));
            assert_eq!(limits.for_coin("BTC").order_usd, n("1000"), "the default");
            assert_eq!(limits.for_coin("ETH").instrument_usd, n("5000"));
            // Holding 38 at 100: buying 5 more makes 4,300, past the class's
            // 4,000 though within the default's 5,000.
            let e = check_algo(
                &order(Side::Bid, "5", "100", gtc, false),
                "s1",
                Some(&limits),
                &view("38"),
            )
            .unwrap_err();
            assert!(
                e.contains("instrument_usd") && e.contains("commodities"),
                "{e}"
            );
            // Over the class's figure already, a reducing sell still passes.
            assert!(
                check_algo(
                    &order(Side::Ask, "5", "100", gtc, false),
                    "s1",
                    Some(&limits),
                    &view("45")
                )
                .is_ok()
            );
            // A record with no classes limits every coin by its defaults.
            let flat = algo_limits_of(&serde_json::json!({
                "limits": {"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000"}
            }))
            .unwrap();
            assert!(
                check_algo(
                    &order(Side::Bid, "5", "100", gtc, false),
                    "s1",
                    Some(&flat),
                    &view("38")
                )
                .is_ok()
            );
        }

        // ---- options: worth, greeks and pricing (add-derive-algo-execution) ----

        const NOW: i64 = 1_800_000_000_000_000;
        const CALL: &str = "BTC-20261225-60000-C";

        fn option_order(ticker: &str, side: Side, size: &str, price: &str) -> Command {
            Command::Place(Place {
                cloid: "0xb".into(),
                ticker: Ticker::new(ticker).unwrap(),
                dex: None,
                side,
                size: n(size),
                price: n(price),
                time_in_force: TimeInForce::Gtc,
                reduce_only: false,
                venue_reduce_only: false,
                trigger: None,
                attached: None,
            })
        }

        /// An algo with roomy dollar limits and the BTC greek limits given.
        fn option_limits(order: &str, delta: &str, vega: &str) -> super::super::checks::AlgoLimits {
            super::super::checks::algo_limits_of(&serde_json::json!({
                "limits": {
                    "order_usd": order, "instrument_usd": "1000000", "gross_usd": "1000000",
                    "greeks": {"BTC": {"delta_usd": delta, "gamma_usd": "1000000", "vega_usd": vega}}
                }
            }))
            .unwrap()
        }

        /// A view pricing `CALL` at `delta` and `vega`, BTC marked at `mark`, both
        /// `age` seconds old, holding `held` of the call.
        fn priced(delta: &str, vega: &str, mark: &str, age: i64, held: &str) -> View {
            let at = NOW - age * 1_000_000;
            View {
                positions: vec![StrategyPosition {
                    coin: CALL.into(),
                    size: n(held),
                    entry_price: n("2000"),
                }],
                rebuilt: true,
                pricing: BTreeMap::from([(
                    CALL.to_string(),
                    super::super::checks::Greeks {
                        delta: n(delta),
                        gamma: n("0"),
                        vega: n(vega),
                        at_micros: at,
                    },
                )]),
                marks: BTreeMap::from([("BTC".to_string(), (n(mark), at))]),
                now_micros: NOW,
                ..View::default()
            }
        }

        #[test]
        fn names_tell_an_option_and_a_perpetual_by_their_underlying() {
            use super::super::checks::{option_underlying, underlying};
            assert_eq!(option_underlying("BTC-20261225-60000-P"), Some("BTC"));
            assert_eq!(option_underlying("WTI-20261218-82_75-C"), Some("WTI"));
            assert_eq!(option_underlying("NVDA-20261218-132-C-4"), Some("NVDA"));
            assert_eq!(option_underlying("BTC-PERP"), None);
            assert_eq!(underlying("BTC-PERP"), Some("BTC"));
            assert_eq!(underlying("ETH-20261218-1500-P"), Some("ETH"));
            // Hyperliquid's coins belong to no option chain.
            assert_eq!(underlying("BTC"), None);
            assert_eq!(underlying("xyz:GOLD"), None);
            assert_eq!(option_underlying("BTC-2026122-60000-C"), None);
            assert_eq!(option_underlying("BTC-20261225-60000-X"), None);
        }

        #[test]
        fn an_option_orders_worth_is_its_delta_notional() {
            use super::super::checks::check_algo;
            // Delta 0.25 at 60,000: 0.2 of the call is worth 3,000 USD, not its premium.
            let e = check_algo(
                &option_order(CALL, Side::Bid, "0.2", "2000"),
                "s1",
                Some(&option_limits("2000", "100000", "100000")),
                &priced("0.25", "10", "60000", 1, "0"),
            )
            .unwrap_err();
            assert!(e.contains("worth 3000") && e.contains("order_usd"), "{e}");
            // At 0.1 it is worth 1,500, within 2,000.
            assert!(
                check_algo(
                    &option_order(CALL, Side::Bid, "0.1", "2000"),
                    "s1",
                    Some(&option_limits("2000", "100000", "100000")),
                    &priced("0.25", "10", "60000", 1, "0"),
                )
                .is_ok()
            );
        }

        #[test]
        fn an_option_over_its_underlyings_vega_limit_is_refused() {
            use super::super::checks::check_algo;
            // Holding 9 at vega 20: 180 a point, limit 200. Two more add 40.
            let e = check_algo(
                &option_order(CALL, Side::Bid, "2", "2000"),
                "s1",
                Some(&option_limits("1000000", "100000000", "200")),
                &priced("0.25", "20", "60000", 1, "9"),
            )
            .unwrap_err();
            assert!(e.contains("BTC vega_usd limit of 200"), "{e}");
            // Selling one brings vega toward zero, and is taken.
            assert!(
                check_algo(
                    &option_order(CALL, Side::Ask, "1", "2000"),
                    "s1",
                    Some(&option_limits("1000000", "100000000", "200")),
                    &priced("0.25", "20", "60000", 1, "9"),
                )
                .is_ok()
            );
        }

        #[test]
        fn a_hedge_that_brings_delta_toward_zero_is_taken_over_the_limit() {
            use super::super::checks::check_algo;
            // 2 calls at delta 0.7, BTC at 1,000: +1,400 USD of delta, limit 1,000.
            let v = priced("0.7", "0", "1000", 1, "2");
            let limits = option_limits("1000000", "1000", "1000000");
            assert!(
                check_algo(
                    &option_order("BTC-PERP", Side::Ask, "1", "1000"),
                    "s1",
                    Some(&limits),
                    &v
                )
                .is_ok(),
                "selling 1,000 USD of the perpetual takes delta to +400"
            );
            let e = check_algo(
                &option_order("BTC-PERP", Side::Bid, "1", "1000"),
                "s1",
                Some(&limits),
                &v,
            )
            .unwrap_err();
            assert!(e.contains("BTC delta_usd limit of 1000"), "{e}");
        }

        #[test]
        fn stale_option_pricing_refuses_a_new_order_and_never_a_cancel() {
            use super::super::checks::check_algo;
            let limits = option_limits("1000000", "1000000", "1000000");
            let e = check_algo(
                &option_order(CALL, Side::Bid, "0.1", "2000"),
                "s1",
                Some(&limits),
                &priced("0.25", "10", "60000", 180, "0"),
            )
            .unwrap_err();
            assert!(e.contains(CALL) && e.contains("180 s old"), "{e}");
            let cancel = Command::Cancel {
                cloid: "0xb".into(),
                ticker: Ticker::new(CALL).unwrap(),
                dex: None,
            };
            assert!(
                check_algo(
                    &cancel,
                    "s1",
                    Some(&limits),
                    &priced("0.25", "10", "60000", 180, "0")
                )
                .is_ok()
            );
            // No pricing at all is refused the same way.
            let mut v = priced("0.25", "10", "60000", 1, "0");
            v.pricing.clear();
            let e = check_algo(
                &option_order(CALL, Side::Bid, "0.1", "2000"),
                "s1",
                Some(&limits),
                &v,
            )
            .unwrap_err();
            assert!(e.contains("no venue pricing"), "{e}");
        }

        #[test]
        fn a_chains_class_limits_each_option_it_admits() {
            use super::super::checks::{algo_limits_of, check_algo};
            let limits = algo_limits_of(&serde_json::json!({
                "limits": {
                    "order_usd": "1000000", "instrument_usd": "1000000", "gross_usd": "1000000",
                    "classes": {"crypto": {"order_usd": "1000"}},
                    "greeks": {"BTC": {"delta_usd": "1000000", "gamma_usd": "1000000",
                                       "vega_usd": "1000000"}}
                },
                "scope": [{"venue": "derive-xyz", "chain": "BTC", "max_days": 30, "class": "crypto"}]
            }))
            .unwrap();
            assert_eq!(limits.figured_class(CALL), Some("crypto"));
            // 0.1 at delta 0.25 and 60,000 is 1,500 USD, over crypto's 1,000.
            let e = check_algo(
                &option_order(CALL, Side::Bid, "0.1", "2000"),
                "s1",
                Some(&limits),
                &priced("0.25", "10", "60000", 1, "0"),
            )
            .unwrap_err();
            assert!(e.contains("order_usd") && e.contains("crypto"), "{e}");
            // The perpetual is no option of the chain: the default.
            assert_eq!(limits.figured_class("BTC-PERP"), None);
        }

        #[test]
        fn an_option_is_refused_without_its_underlyings_greek_limits() {
            use super::super::checks::{algo_limits_of, check_algo};
            let dollars_only = algo_limits_of(&serde_json::json!({
                "limits": {"order_usd": "1000000", "instrument_usd": "1000000", "gross_usd": "1000000"}
            }))
            .unwrap();
            let e = check_algo(
                &option_order(CALL, Side::Bid, "0.1", "2000"),
                "s1",
                Some(&dollars_only),
                &priced("0.25", "10", "60000", 1, "0"),
            )
            .unwrap_err();
            assert!(e.contains("no greek limits for BTC"), "{e}");
            // A Hyperliquid coin is no option's, and needs none.
            assert!(
                check_algo(
                    &order(Side::Bid, "1", "100", TimeInForce::Gtc, false),
                    "s1",
                    Some(&dollars_only),
                    &view("0")
                )
                .is_ok()
            );
        }

        #[test]
        fn reduce_only_is_the_strategys_own() {
            let gtc = TimeInForce::Gtc;
            // s1 long 1, the account flat: selling 1 reduce-only is s1's to do.
            assert!(
                check(
                    &order(Side::Ask, "1", "100", gtc, true),
                    "s1",
                    Some(&limits()),
                    &view("1")
                )
                .is_ok()
            );
            let e = check(
                &order(Side::Ask, "2", "100", gtc, true),
                "s1",
                Some(&limits()),
                &view("1"),
            )
            .unwrap_err();
            assert!(e.contains("exceeds s1's position"), "{e}");
            let e = check(
                &order(Side::Bid, "1", "100", gtc, true),
                "s1",
                Some(&limits()),
                &view("1"),
            )
            .unwrap_err();
            assert!(e.contains("would not reduce"), "{e}");
        }

        #[test]
        fn an_order_crossing_another_strategys_resting_order_is_refused_unless_post_only() {
            let mut v = view("0");
            v.open_orders = BTreeMap::from([(
                "s2".to_string(),
                vec![OpenOrder {
                    coin: "BTC".into(),
                    side: Side::Ask,
                    cloid: "0xb".into(),
                    order_id: "1".into(),
                    remaining: Some(n("1")),
                    price: Some(n("100")),
                    trigger: None,
                    twap: false,
                }],
            )]);
            let e = check(
                &order(Side::Bid, "1", "100.5", TimeInForce::Gtc, false),
                "s1",
                Some(&limits()),
                &v,
            )
            .unwrap_err();
            assert!(e.contains("cross s2's"), "{e}");
            assert!(
                check(
                    &order(Side::Bid, "1", "99", TimeInForce::Gtc, false),
                    "s1",
                    Some(&limits()),
                    &v
                )
                .is_ok()
            );
            assert!(
                check(
                    &order(Side::Bid, "1", "100.5", TimeInForce::Alo, false),
                    "s1",
                    Some(&limits()),
                    &v
                )
                .is_ok()
            );
        }

        #[test]
        fn the_ledgers_status_says_whether_an_account_is_trusted() {
            use super::super::checks::ledger_untrusted;
            let ok = serde_json::json!({"accounts": {"acct_s1": {
                "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}});
            assert_eq!(ledger_untrusted(Some(&ok), "acct_s1"), None);
            let lost = serde_json::json!({"accounts": {"acct_s1": {
                "stream_connected": true, "events": {"fills": {"reach": "lost"}}}}});
            assert!(
                ledger_untrusted(Some(&lost), "acct_s1")
                    .unwrap()
                    .contains("lost")
            );
            let down = serde_json::json!({"accounts": {"acct_s1": {"stream_connected": false}}});
            assert!(
                ledger_untrusted(Some(&down), "acct_s1")
                    .unwrap()
                    .contains("not connected")
            );
            assert!(ledger_untrusted(None, "acct_s1").is_some());
            assert!(ledger_untrusted(Some(&ok), "acct_s2").is_some());
        }

        #[test]
        fn a_shared_accounts_old_history_is_not_asked_and_its_stream_is() {
            use super::super::checks::{ledger_untrusted, ledger_untrusted_shared};
            // The venue no longer serves fills as old as the account's
            // positions: the ledger states that for good.
            let lost = serde_json::json!({"accounts": {"acct": {
                "stream_connected": true, "events": {"fills": {"reach": "lost"}}}}});
            assert_eq!(ledger_untrusted_shared(Some(&lost), "acct"), None);
            assert!(
                ledger_untrusted(Some(&lost), "acct").is_some(),
                "an algo account's is"
            );
            // Everything else refuses a shared account as it does any other.
            let down = serde_json::json!({"accounts": {"acct": {
                "stream_connected": false, "events": {"fills": {"reach": "consistent"}}}}});
            assert!(
                ledger_untrusted_shared(Some(&down), "acct")
                    .unwrap()
                    .contains("not connected")
            );
            assert!(
                ledger_untrusted_shared(None, "acct")
                    .unwrap()
                    .contains("cannot be read")
            );
            assert!(
                ledger_untrusted_shared(Some(&lost), "acct_s9")
                    .unwrap()
                    .contains("names no acct_s9")
            );
        }

        #[test]
        fn untrusted_views_stop_orders_and_never_cancels() {
            let cancel = Command::Cancel {
                cloid: "0xa".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            };
            let mut v = view("0");
            v.mismatched = vec!["BTC".into()];
            let e = check(
                &order(Side::Bid, "1", "100", TimeInForce::Gtc, false),
                "s1",
                Some(&limits()),
                &v,
            )
            .unwrap_err();
            assert!(e.contains("BTC is mismatched"), "{e}");
            assert!(check(&cancel, "s1", Some(&limits()), &v).is_ok());
            let mut v = view("0");
            v.untrusted = Some("its fills are lost".into());
            assert!(
                check(
                    &order(Side::Bid, "1", "100", TimeInForce::Gtc, false),
                    "s1",
                    Some(&limits()),
                    &v
                )
                .is_err()
            );
            let mut v = view("0");
            v.rebuilt = false;
            assert!(
                check(
                    &order(Side::Bid, "1", "100", TimeInForce::Gtc, false),
                    "s1",
                    Some(&limits()),
                    &v
                )
                .is_err()
            );
        }
    }

    mod client_checks_tests {
        use super::super::checks::{ClientLimits, ClientView, check_client};
        use super::super::window::OpenOrder;
        use super::super::*;
        use std::collections::BTreeMap;
        use std::str::FromStr;

        fn n(s: &str) -> Num {
            Num::from_str(s).unwrap()
        }

        fn limits() -> ClientLimits {
            ClientLimits {
                order_usd: Some(n("1000")),
                instrument_usd: Some(n("5000")),
                twap_usd: None,
            }
        }

        /// The account holding `held` BTC, opened by hand or not.
        fn view(held: &str) -> ClientView {
            ClientView {
                positions: BTreeMap::from([("BTC".to_string(), n(held))]),
                baseline: true,
                ..ClientView::default()
            }
        }

        fn order(side: Side, size: &str, price: &str, reduce: bool) -> Command {
            Command::Place(Place {
                cloid: "0x67630001d08b5822836dbc79c3582dbb".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                size: n(size),
                price: n(price),
                time_in_force: TimeInForce::Gtc,
                reduce_only: reduce,
                venue_reduce_only: reduce,
                trigger: None,
                attached: None,
            })
        }

        /// A trigger of `kind` at `price` on a held position, closing on `side`.
        fn trigger(side: Side, kind: TriggerKind, price: &str) -> Command {
            let Command::Place(mut p) = order(side, "0", price, true) else {
                unreachable!()
            };
            p.trigger = Some(Trigger {
                kind,
                price: n(price),
            });
            Command::Place(p)
        }

        /// An entry on `side` at `price` carrying the two prices given.
        fn entry(side: Side, price: &str, tp: Option<&str>, sl: Option<&str>) -> Command {
            let Command::Place(mut p) = order(side, "0.005", price, false) else {
                unreachable!()
            };
            p.attached = Some(Attached {
                take_profit: tp.map(n),
                stop_loss: sl.map(n),
            });
            Command::Place(p)
        }

        /// A TWAP of `size` BTC on `side` over `minutes`, valued at `mid`.
        fn twap(side: Side, size: &str, minutes: u32, mid: &str, reduce: bool) -> Command {
            Command::PlaceTwap(crate::exec::PlaceTwap {
                cloid: "0x67630001d08b5822836dbc79c3582dbc".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                size: n(size),
                minutes,
                mid: n(mid),
                venue_reduce_only: reduce,
            })
        }

        fn twap_limits(twap: &str, instrument: &str) -> ClientLimits {
            ClientLimits {
                order_usd: Some(n("1000")),
                instrument_usd: Some(n(instrument)),
                twap_usd: Some(n(twap)),
            }
        }

        #[test]
        fn a_twap_is_held_to_the_venues_bounds_on_its_length() {
            let l = twap_limits("50000", "100000");
            for minutes in [2, 4, 1441] {
                let why = check_client(
                    &twap(Side::Bid, "0.1", minutes, "100000", false),
                    &l,
                    &view("0"),
                )
                .unwrap_err();
                assert!(
                    why.contains("outside the venue's bounds of 5 to 1440"),
                    "{why}"
                );
            }
            for minutes in [5, 60, 1440] {
                check_client(
                    &twap(Side::Bid, "0.1", minutes, "100000", false),
                    &l,
                    &view("0"),
                )
                .unwrap();
            }
        }

        #[test]
        fn a_twap_is_held_to_its_own_limit_at_the_mid_and_not_to_the_order_limit() {
            // 0.4 BTC at 100,000 is 40,000: far above order_usd, within twap_usd.
            let l = twap_limits("50000", "100000");
            check_client(&twap(Side::Bid, "0.4", 60, "100000", false), &l, &view("0")).unwrap();
            // 0.6 BTC is 60,000: above twap_usd.
            let why = check_client(&twap(Side::Bid, "0.6", 60, "100000", false), &l, &view("0"))
                .unwrap_err();
            assert!(why.contains("twap_usd limit of 50000"), "{why}");
        }

        #[test]
        fn without_a_twap_limit_a_twap_is_refused_and_a_limit_order_is_not() {
            let why = check_client(
                &twap(Side::Bid, "0.001", 60, "100000", false),
                &limits(),
                &view("0"),
            )
            .unwrap_err();
            assert!(why.contains("no twap_usd limit"), "{why}");
            check_client(
                &order(Side::Bid, "0.001", "100000", false),
                &limits(),
                &view("0"),
            )
            .unwrap();
        }

        #[test]
        fn a_reduce_only_twap_is_held_to_no_limit_and_to_the_position() {
            // Long 3 BTC at 100,000: a 2 BTC sell is 200,000, above every limit.
            let l = twap_limits("50000", "5000");
            check_client(&twap(Side::Ask, "2", 60, "100000", true), &l, &view("3")).unwrap();
            let why = check_client(&twap(Side::Ask, "4", 60, "100000", true), &l, &view("3"))
                .unwrap_err();
            assert!(why.contains("exceeds the account's position"), "{why}");
            let why = check_client(&twap(Side::Bid, "1", 60, "100000", true), &l, &view("3"))
                .unwrap_err();
            assert!(why.contains("would not reduce"), "{why}");
            let why = check_client(&twap(Side::Ask, "1", 60, "100000", true), &l, &view("0"))
                .unwrap_err();
            assert!(why.contains("no position to reduce"), "{why}");
        }

        #[test]
        fn a_twap_is_held_to_the_instrument_limit_whole() {
            // 0.06 BTC at 100,000 is 6,000: within twap_usd, above instrument_usd.
            let l = twap_limits("10000", "5000");
            let why = check_client(
                &twap(Side::Bid, "0.06", 60, "100000", false),
                &l,
                &view("0"),
            )
            .unwrap_err();
            assert!(why.contains("instrument_usd limit of 5000"), "{why}");
        }

        #[test]
        fn the_instrument_limit_counts_a_running_twap() {
            // A buy TWAP with 0.04 BTC (4,000) still to fill, listed as the
            // client's own.
            let running = OpenOrder {
                coin: "BTC".into(),
                side: Side::Bid,
                cloid: "0x67630001d08b5822836dbc79c3582dbd".into(),
                order_id: "4321".into(),
                remaining: Some(n("0.04")),
                price: None,
                trigger: None,
                twap: true,
            };
            let mut v = view("0");
            v.open_orders = vec![running];
            let mut l = twap_limits("10000", "5000");
            l.order_usd = Some(n("2000"));
            // A limit buy of 0.015 BTC (1,500) would reach 5,500.
            let why =
                check_client(&order(Side::Bid, "0.015", "100000", false), &l, &v).unwrap_err();
            assert!(why.contains("instrument_usd limit of 5000"), "{why}");
            // And so would another TWAP of 0.015.
            let why =
                check_client(&twap(Side::Bid, "0.015", 60, "100000", false), &l, &v).unwrap_err();
            assert!(why.contains("instrument_usd limit of 5000"), "{why}");
            // A sell is on the other side, and is not counted with it.
            check_client(&order(Side::Ask, "0.005", "100000", false), &l, &v).unwrap();
        }

        #[test]
        fn a_twap_passes_the_gates_first() {
            let mut v = view("0");
            v.halted = true;
            let l = twap_limits("50000", "100000");
            let why =
                check_client(&twap(Side::Bid, "0.1", 60, "100000", false), &l, &v).unwrap_err();
            assert!(why.contains("halted"), "{why}");
            let mut v = view("0");
            v.mismatched = vec!["BTC".into()];
            let why =
                check_client(&twap(Side::Bid, "0.1", 60, "100000", false), &l, &v).unwrap_err();
            assert!(why.contains("mismatched"), "{why}");
        }

        #[test]
        fn a_trigger_needs_a_position_to_close_on_the_closing_side() {
            // Long 1 BTC: a sell trigger closes it.
            let stop = trigger(Side::Ask, TriggerKind::StopLoss, "95000");
            assert_eq!(check_client(&stop, &limits(), &view("1")), Ok(()));
            // Flat: nothing to protect.
            let flat = check_client(&stop, &limits(), &view("0")).unwrap_err();
            assert!(flat.contains("no position to protect"), "{flat}");
            // Short: a sell would add to it.
            let wrong = check_client(&stop, &limits(), &view("-1")).unwrap_err();
            assert!(wrong.contains("would not close it"), "{wrong}");
            // And a buy trigger closes a short.
            let cover = trigger(Side::Bid, TriggerKind::StopLoss, "105000");
            assert_eq!(check_client(&cover, &limits(), &view("-1")), Ok(()));
        }

        #[test]
        fn a_trigger_is_held_to_no_size_limit_and_needs_none_stated() {
            // 8 BTC at any price is far above an order limit of 1000 USD.
            let stop = trigger(Side::Ask, TriggerKind::StopLoss, "95000");
            assert_eq!(check_client(&stop, &limits(), &view("8")), Ok(()));
            // A client with no limit stated places no order, and still its stop.
            let none = ClientLimits {
                order_usd: None,
                instrument_usd: None,
                twap_usd: None,
            };
            assert_eq!(check_client(&stop, &none, &view("8")), Ok(()));
        }

        #[test]
        fn a_trigger_is_stopped_by_a_halt_and_every_other_gate() {
            let stop = trigger(Side::Ask, TriggerKind::StopLoss, "95000");
            let mut halted = view("1");
            halted.halted = true;
            let refusal = check_client(&stop, &limits(), &halted).unwrap_err();
            assert!(refusal.contains("halted"), "{refusal}");
            let mut stale = view("1");
            stale.exec_stale = true;
            assert!(check_client(&stop, &limits(), &stale).is_err());
            // An amended trigger is a change, and a halt refuses it too.
            let moved = Command::Amend {
                cloid: "0x67630001d08b5822836dbc79c3582dbb".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side: Side::Ask,
                price: n("96000"),
                size: n("0"),
                venue_reduce_only: true,
                trigger: Some(TriggerKind::StopLoss),
            };
            assert_eq!(check_client(&moved, &limits(), &view("1")), Ok(()));
            assert!(
                check_client(&moved, &limits(), &halted)
                    .unwrap_err()
                    .contains("halted")
            );
            // Moved after the position closed: nothing to protect.
            assert!(check_client(&moved, &limits(), &view("0")).is_err());
        }

        #[test]
        fn a_trigger_on_a_position_is_one_shape_and_no_other() {
            let stop = || {
                let Command::Place(p) = trigger(Side::Ask, TriggerKind::StopLoss, "95000") else {
                    unreachable!()
                };
                p
            };
            let refused =
                |p: Place| check_client(&Command::Place(p), &limits(), &view("1")).unwrap_err();
            let mut sized = stop();
            sized.size = n("0.5");
            assert!(refused(sized).contains("states no size"));
            let mut opening = stop();
            opening.venue_reduce_only = false;
            assert!(refused(opening).contains("reduce-only"));
            let mut fleeting = stop();
            fleeting.time_in_force = TimeInForce::Ioc;
            assert!(refused(fleeting).contains("rests until cancelled"));
            let mut two_prices = stop();
            two_prices.price = n("94000");
            assert!(refused(two_prices).contains("its trigger price"));
            let mut both = stop();
            both.attached = Some(Attached {
                take_profit: Some(n("99000")),
                stop_loss: None,
            });
            assert!(refused(both).contains("carries no take-profit"));
        }

        #[test]
        fn an_entrys_prices_are_each_on_their_side_of_its_own_price() {
            let flat = view("0");
            // A buy at 90,000: profit above, loss below.
            for (tp, sl, ok) in [
                (Some("95000"), Some("87000"), true),
                (Some("95000"), None, true),
                (None, Some("87000"), true),
                (Some("89000"), None, false),
                (None, Some("91000"), false),
                (Some("90000"), None, false),
                (None, None, false),
            ] {
                let got = check_client(&entry(Side::Bid, "90000", tp, sl), &limits(), &flat);
                assert_eq!(got.is_ok(), ok, "buy tp {tp:?} sl {sl:?}: {got:?}");
            }
            // A sell at 90,000: the other way round.
            assert!(
                check_client(
                    &entry(Side::Ask, "90000", Some("87000"), Some("93000")),
                    &limits(),
                    &flat
                )
                .is_ok()
            );
            let wrong = check_client(
                &entry(Side::Ask, "90000", Some("93000"), None),
                &limits(),
                &flat,
            )
            .unwrap_err();
            assert!(
                wrong.contains(
                    "a take-profit on a short position must be below the entry's price of 90000"
                ),
                "{wrong}"
            );
            // The entry itself is a limit order still: its own limits hold.
            let large = {
                let Command::Place(mut p) = entry(Side::Bid, "90000", Some("95000"), None) else {
                    unreachable!()
                };
                p.size = n("1");
                Command::Place(p)
            };
            assert!(
                check_client(&large, &limits(), &flat)
                    .unwrap_err()
                    .contains("order_usd")
            );
            // A reduce-only order opens nothing to protect.
            let closing = {
                let Command::Place(mut p) = entry(Side::Ask, "90000", Some("87000"), None) else {
                    unreachable!()
                };
                p.reduce_only = true;
                p.venue_reduce_only = true;
                Command::Place(p)
            };
            assert!(
                check_client(&closing, &limits(), &view("1"))
                    .unwrap_err()
                    .contains("opens nothing")
            );
        }

        fn amend(side: Side, size: &str, price: &str, reduce: bool) -> Command {
            Command::Amend {
                cloid: "0x67630001d08b5822836dbc79c3582dbb".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                price: n(price),
                size: n(size),
                venue_reduce_only: reduce,
                trigger: None,
            }
        }

        fn resting(side: Side, size: &str) -> OpenOrder {
            OpenOrder {
                coin: "BTC".into(),
                side,
                cloid: "0x67630001d08b5822836dbc79c3582dbb".into(),
                order_id: "1".into(),
                remaining: Some(n(size)),
                price: Some(n("100")),
                trigger: None,
                twap: false,
            }
        }

        fn cancels() -> [Command; 2] {
            [
                Command::Cancel {
                    cloid: "0x67630001d08b5822836dbc79c3582dbb".into(),
                    ticker: Ticker::new("BTC").unwrap(),
                    dex: None,
                },
                Command::CancelStrategy,
            ]
        }

        #[test]
        fn the_order_limit_refuses_naming_itself() {
            // 12 at 100 is 1,200 USD against 1,000.
            let e = check_client(&order(Side::Bid, "12", "100", false), &limits(), &view("0"))
                .unwrap_err();
            assert!(e.contains("order_usd") && e.contains("1200"), "{e}");
            assert!(
                check_client(&order(Side::Bid, "10", "100", false), &limits(), &view("0")).is_ok()
            );
            let e = check_client(&amend(Side::Bid, "12", "100", false), &limits(), &view("0"))
                .unwrap_err();
            assert!(e.contains("order_usd"), "{e}");
        }

        #[test]
        fn the_instrument_limit_counts_what_was_opened_by_hand() {
            // 48 held at 100 is 4,800 USD; 5 more would make 5,300 against 5,000.
            let e = check_client(&order(Side::Bid, "5", "100", false), &limits(), &view("48"))
                .unwrap_err();
            assert!(e.contains("instrument_usd") && e.contains("5300"), "{e}");
            assert!(
                check_client(&order(Side::Bid, "2", "100", false), &limits(), &view("48")).is_ok()
            );
            // A short counts the same way.
            let e = check_client(
                &order(Side::Ask, "5", "100", false),
                &limits(),
                &view("-48"),
            )
            .unwrap_err();
            assert!(e.contains("instrument_usd"), "{e}");
        }

        #[test]
        fn the_instrument_limit_counts_the_clients_resting_orders_on_the_same_side() {
            let mut v = view("40");
            v.open_orders = vec![resting(Side::Bid, "8")];
            // 40 held, 8 resting, 5 more: 5,300 USD.
            let e = check_client(&order(Side::Bid, "5", "100", false), &limits(), &v).unwrap_err();
            assert!(e.contains("instrument_usd"), "{e}");
            // The other side's resting order adds nothing to a buy.
            v.open_orders = vec![resting(Side::Ask, "8")];
            assert!(check_client(&order(Side::Bid, "5", "100", false), &limits(), &v).is_ok());
            // An amendment does not count the order it replaces.
            v.open_orders = vec![resting(Side::Bid, "8")];
            assert!(check_client(&amend(Side::Bid, "9", "100", false), &limits(), &v).is_ok());
            let e =
                check_client(&amend(Side::Bid, "10.5", "100", false), &limits(), &v).unwrap_err();
            assert!(e.contains("order_usd"), "{e}");
        }

        #[test]
        fn an_order_that_reduces_passes_the_instrument_limit() {
            // 80 held at 100 is 8,000 USD, already above 5,000: selling 9 is
            // not refused by the instrument limit.
            assert!(
                check_client(&order(Side::Ask, "9", "100", false), &limits(), &view("80")).is_ok()
            );
            // The order limit still holds for an order that is not reduce-only.
            let e = check_client(
                &order(Side::Ask, "12", "100", false),
                &limits(),
                &view("80"),
            )
            .unwrap_err();
            assert!(e.contains("order_usd"), "{e}");
        }

        #[test]
        fn reduce_only_is_the_accounts_and_passes_both_limits() {
            // +300 held is 30,000 USD: closing 200 reduce-only is worth 20,000,
            // above both limits, and passes.
            assert!(
                check_client(
                    &order(Side::Ask, "200", "100", true),
                    &limits(),
                    &view("300")
                )
                .is_ok()
            );
            assert!(
                check_client(
                    &amend(Side::Ask, "300", "101", true),
                    &limits(),
                    &view("300")
                )
                .is_ok()
            );
            let e = check_client(&order(Side::Ask, "4", "100", true), &limits(), &view("3"))
                .unwrap_err();
            assert!(e.contains("exceeds the account's position of 3"), "{e}");
            let e = check_client(&order(Side::Ask, "1", "100", true), &limits(), &view("0"))
                .unwrap_err();
            assert!(e.contains("no position to reduce"), "{e}");
            let e = check_client(&order(Side::Bid, "1", "100", true), &limits(), &view("3"))
                .unwrap_err();
            assert!(e.contains("would not reduce"), "{e}");
            // A short is reduced by buying.
            assert!(
                check_client(&order(Side::Bid, "3", "100", true), &limits(), &view("-3")).is_ok()
            );
        }

        #[test]
        fn a_missing_limit_refuses_naming_it_and_cancels_still_pass() {
            let no_instrument = ClientLimits {
                order_usd: Some(n("1000")),
                instrument_usd: None,
                twap_usd: None,
            };
            let e = check_client(
                &order(Side::Bid, "1", "100", false),
                &no_instrument,
                &view("0"),
            )
            .unwrap_err();
            assert!(e.contains("no instrument_usd limit"), "{e}");
            let no_order = ClientLimits {
                order_usd: None,
                instrument_usd: Some(n("5000")),
                twap_usd: None,
            };
            let e = check_client(&amend(Side::Bid, "1", "100", false), &no_order, &view("0"))
                .unwrap_err();
            assert!(e.contains("no order_usd limit"), "{e}");
            // Every placement, a reduce-only one as well.
            assert!(
                check_client(&order(Side::Ask, "1", "100", true), &no_order, &view("3")).is_err()
            );
            for cancel in cancels() {
                assert!(check_client(&cancel, &ClientLimits::default(), &view("0")).is_ok());
            }
        }

        #[test]
        fn each_gate_refuses_naming_its_case() {
            let buy = order(Side::Bid, "1", "100", false);
            type Set = fn(&mut ClientView);
            let cases: [(Set, &str); 5] = [
                (|v| v.halted = true, "halted"),
                (|v| v.exec_stale = true, "galata-exec is not running"),
                (
                    |v| v.baseline = false,
                    "has not recorded the account's positions",
                ),
                (
                    |v| v.untrusted = Some("the ledger states its fills lost".into()),
                    "cannot be trusted: the ledger states its fills lost",
                ),
                (|v| v.mismatched = vec!["BTC".into()], "BTC is mismatched"),
            ];
            for (set, names) in cases {
                let mut v = view("0");
                set(&mut v);
                let e = check_client(&buy, &limits(), &v).unwrap_err();
                assert!(e.contains(names), "{names}: {e}");
                let e =
                    check_client(&amend(Side::Bid, "1", "100", false), &limits(), &v).unwrap_err();
                assert!(e.contains(names), "{names}: {e}");
                // A reduce-only order is a new order too.
                let mut held = view("3");
                set(&mut held);
                assert!(
                    check_client(&order(Side::Ask, "1", "100", true), &limits(), &held).is_err()
                );
            }
            // Another coin's mismatch stops nothing on this one.
            let mut v = view("0");
            v.mismatched = vec!["ETH".into()];
            assert!(check_client(&buy, &limits(), &v).is_ok());
        }

        #[test]
        fn a_cancel_passes_every_gate() {
            let v = ClientView {
                positions: BTreeMap::new(),
                open_orders: Vec::new(),
                mismatched: vec!["BTC".into()],
                baseline: false,
                untrusted: Some("the ledger's stream is not connected".into()),
                halted: true,
                exec_stale: true,
            };
            for cancel in cancels() {
                assert_eq!(check_client(&cancel, &limits(), &v), Ok(()));
            }
        }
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

    #[test]
    fn a_position_set_states_its_resyncs_and_reads_one_written_before_them() {
        use super::window::Positions;
        // Written before resyncs existed: none.
        let old: Positions = serde_json::from_str(r#"{"as_of_ms":1,"positions":[]}"#).unwrap();
        assert!(old.resynced.is_empty());
        // None is not written, so an older reader's bytes are unchanged.
        assert_eq!(
            serde_json::to_string(&old).unwrap(),
            r#"{"as_of_ms":1,"positions":[]}"#
        );
        let mut set = old;
        set.resynced.insert("xyz:GOLD".into(), 7);
        let text = serde_json::to_string(&set).unwrap();
        assert_eq!(serde_json::from_str::<Positions>(&text).unwrap(), set);
    }
}
