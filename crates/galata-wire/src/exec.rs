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

/// **The checks a real algo order passes before it is signed**
/// (`algo-pretrade-checks`), the same at galata-markets and again at
/// galata-exec. Pure: each caller gathers the view, these judge it.
pub mod checks {
    use std::collections::BTreeMap;

    use crate::{Num, Side};

    use super::window::{OpenOrder, StrategyPosition};
    use super::{Command, Place, TimeInForce};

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
    }

    /// **Whether the ledger's account can be trusted**, judged from the
    /// ledger's status report: its account stream connected, and its fills'
    /// history not stated lost. `Some(why)` where it cannot.
    pub fn ledger_untrusted(report: Option<&serde_json::Value>, alias: &str) -> Option<String> {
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
        if account["events"]["fills"]["reach"] == "lost" {
            return Some(format!("the ledger states {alias}'s fills lost"));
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
    }

    impl AlgoLimits {
        /// The defaults alone, no class stated.
        pub fn flat(defaults: Limits) -> AlgoLimits {
            AlgoLimits {
                defaults,
                classes: BTreeMap::new(),
                class_of: BTreeMap::new(),
            }
        }

        /// The class whose own figures limit `coin`, where one does.
        pub fn figured_class(&self, coin: &str) -> Option<&str> {
            self.class_of
                .get(coin)
                .filter(|c| self.classes.contains_key(c.as_str()))
                .map(String::as_str)
        }

        /// **The limits in force for `coin`**: its class's figures where
        /// stated, else the defaults; gross always the algo's.
        pub fn for_coin(&self, coin: &str) -> Limits {
            let own = self
                .class_of
                .get(coin)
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
        Some(AlgoLimits {
            defaults,
            classes,
            class_of,
        })
    }

    /// The coin a placement or amendment is for; `None` for a cancel.
    pub fn command_coin(command: &Command) -> Option<String> {
        match command {
            Command::Place(Place { ticker, dex, .. }) | Command::Amend { ticker, dex, .. } => {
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
        })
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

        let worth = size * price;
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
        let exposure = worst * price;
        if exposure > limits.instrument_usd && worst > held.abs() {
            return Err(format!(
                "{strategy}'s {c} could reach {} USD, above the instrument_usd limit of {}",
                exposure.round_dp(2),
                limits.instrument_usd
            ));
        }
        let others: Num = view
            .positions
            .iter()
            .filter(|p| p.coin != c)
            .map(|p| p.size.abs() * p.entry_price)
            .sum();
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
            let ok = serde_json::json!({"accounts": {"main_s1": {
                "stream_connected": true, "events": {"fills": {"reach": "unknown"}}}}});
            assert_eq!(ledger_untrusted(Some(&ok), "main_s1"), None);
            let lost = serde_json::json!({"accounts": {"main_s1": {
                "stream_connected": true, "events": {"fills": {"reach": "lost"}}}}});
            assert!(
                ledger_untrusted(Some(&lost), "main_s1")
                    .unwrap()
                    .contains("lost")
            );
            let down = serde_json::json!({"accounts": {"main_s1": {"stream_connected": false}}});
            assert!(
                ledger_untrusted(Some(&down), "main_s1")
                    .unwrap()
                    .contains("not connected")
            );
            assert!(ledger_untrusted(None, "main_s1").is_some());
            assert!(ledger_untrusted(Some(&ok), "main_s2").is_some());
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
