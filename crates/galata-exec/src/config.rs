//! **`[exec.<venue>]`, parsed strictly** (`execution-gateway`, task 6.1).
//!
//! ```toml
//! # the machine's overlay only: never committed
//! [exec.hyperliquid]
//! network = "mainnet"            # or "testnet"
//! allow_mainnet = true           # mainnet needs it said
//! master = "acct"                # the ledger's declared master alias
//! accounts = ["acct_s1"]         # algo accounts: the sub-accounts algos trade; never the master
//! shared = ["acct"]              # optional: shared accounts, the master or its sub-accounts
//! agent_key_var = "GALATA_EXEC_HL_AGENT_KEY"
//! agent_key_warn_days = 14
//! exec_share = 0.25              # with the ledger's and capture's, at most 1
//! guard_key_var = "GALATA_EXEC_HL_AGENT_KEY"   # the same wallet, or one of its own
//! heartbeat_stale_secs = 20      # the guard cancels past this
//! books_from_ms = 1796330000000  # optional: the window counts fills from here
//! adopt_after_ms = 60000         # a position no algo holds is the hand's after this; 0 never
//! action_cap_share = 0.9         # new orders stop at this share of the venue's daily cap
//!
//! [exec.derive-xyz]             # (add-derive-algo-execution)
//! network = "mainnet"
//! allow_mainnet = true
//! master = "purse"               # the wallet's alias in the ledger
//! accounts = ["purse_s4", "purse_s5"]
//! universes = { purse_s4 = "PRIME", purse_s5 = "RWA" }   # the venue's names, each account's one
//! agent_key_var = "GALATA_EXEC_DERIVE_SESSION_KEY"
//! guard_key_var = "GALATA_EXEC_GUARD_DERIVE_SESSION_KEY"
//! exec_share = 0.5               # of the wallet's non-matching budget, with the ledger's and margin's at most 1
//! matching_share = 0.5           # of the wallet's matching budget, leaving the owner the rest
//! order_lifetime_secs = 120      # an order's signature lives at most this: 60..=300
//! key_check_secs = 300           # the session key is checked again this often: 60..=3600
//! max_wait_secs = 5              # a renewal or new order waits for budget at most this: 1..=30
//!
//! [exec.hyperliquid.clients.mcp] # optional: a client granted real orders
//! accounts = ["acct"]            # shared accounts alone
//! order_usd = "..."              # each a positive decimal, as text
//! instrument_usd = "..."
//! price_band_pct = 5
//! orders_per_minute = 10
//! ```
//!
//! **Two kinds of account** (`execution-gateway`, `shared-account-orders`). On
//! an algo account galata-exec owns every order. A shared account is one the
//! owner also trades by hand: galata-exec touches only the orders it placed
//! there, and takes them from granted clients, never from an algo. An alias is
//! under one list or the other, never both. `shared` and `clients` are read by
//! `galata_wire::shared`, the parser galata-markets reads them with.
//!
//! Every variable named here holds a secret; the table holds only names.

use std::collections::BTreeMap;

use galata_datawatch::config::Config;
use galata_wire::shared::{ClientTable, Shared, SharedError};
use serde::Deserialize;

/// The network an execution venue is traded on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    /// The venue's main network: real money.
    Mainnet,
    /// Its test network.
    Testnet,
}

/// One venue's execution settings, as written.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecVenue {
    /// Which network.
    pub network: Network,
    /// Mainnet trading switched on: required on mainnet.
    #[serde(default)]
    pub allow_mainnet: bool,
    /// The ledger's declared master alias whose API wallet signs.
    pub master: String,
    /// The algo accounts: the sub-accounts algos trade, by the ledger's
    /// aliases. May be empty only where `shared` names an account.
    pub accounts: Vec<String>,
    /// **The shared accounts**: the master or its sub-accounts, which the
    /// owner also trades by hand. Absent, none.
    #[serde(default)]
    pub shared: Vec<String>,
    /// Each client granted real orders on this venue's shared accounts, with
    /// its accounts and limits. Absent, none.
    #[serde(default)]
    pub clients: BTreeMap<String, ClientTable>,
    /// The variable holding galata-exec's API wallet key.
    pub agent_key_var: String,
    /// Days before the API wallet expires from which the status warns.
    #[serde(default = "warn_days")]
    pub agent_key_warn_days: u32,
    /// galata-exec's share of the venue's request budget.
    pub exec_share: f64,
    /// The variable holding the API wallet key the guard signs its cancels
    /// with: galata-exec's own, or a wallet of its own.
    pub guard_key_var: String,
    /// How old galata-exec's heartbeat may be before the guard cancels.
    #[serde(default = "stale_secs")]
    pub heartbeat_stale_secs: u64,
    /// **The time its books start**, in ms: the strategy window counts the
    /// venue's fills from this time on, and none before. Absent, the
    /// account's whole history. Set only while the accounts are flat and no
    /// order rests: the books then start empty, as the venue is. It resets
    /// an algo's books after hand trades it cannot explain (2026-12-03).
    #[serde(default)]
    pub books_from_ms: Option<u64>,
    /// **How long an algo account's coin may differ from the venue's
    /// position before the difference is adopted as the hand's**, in ms
    /// (`adopt-hand-positions-on-algo-accounts`): from then the coin is no
    /// longer mismatched, and no order is sent. Zero never adopts, and a
    /// hand position then mismatches its coin for as long as it stands.
    #[serde(default = "adopt_after")]
    pub adopt_after_ms: u64,
    /// Require a durable placement claim before sending a new order.
    #[serde(default)]
    pub journal_placements: bool,
    /// The share of the venue's daily action cap from which new orders are
    /// refused.
    #[serde(default = "cap_share")]
    pub action_cap_share: f64,
    /// **Each account's risk universe**, by the venue's own name: Derive's
    /// alone, required for each of its accounts (`derive-execution`, "Each
    /// subaccount trades only its declared risk universe").
    #[serde(default)]
    pub universes: BTreeMap<String, String>,
    /// **How long a Derive order's signature lives**, in seconds, 60 to 300:
    /// the venue removes an order whose signature has lapsed, so this bounds
    /// how long one outlives galata-exec and its guard together. galata-exec
    /// renews an order the algo keeps before it lapses. Derive's alone;
    /// [`ORDER_LIFETIME_SECS`] where not set.
    #[serde(default)]
    pub order_lifetime_secs: Option<u64>,
    /// **galata-exec's share of the wallet's matching budget**: Derive's
    /// alone; [`MATCHING_SHARE`] where not set, leaving the owner the rest.
    #[serde(default)]
    pub matching_share: Option<f64>,
    /// **How often galata-exec checks its Derive session key again**, in
    /// seconds: its scopes, its subaccounts and its expiry. Derive's alone;
    /// [`KEY_CHECK_SECS`] where not set.
    #[serde(default)]
    pub key_check_secs: Option<u64>,
    /// **How long a renewal or a new order may wait for the wallet's
    /// budget**, in seconds, before it is refused as rate-limited rather than
    /// sent late. A cancel waits as long as it must. Derive's alone;
    /// [`MAX_WAIT_SECS`] where not set.
    #[serde(default)]
    pub max_wait_secs: Option<u64>,
}

/// Derive's risk universes, by the venue's names (`design/measured.md`,
/// 2026-12-09).
pub const UNIVERSES: [&str; 4] = ["PRIME", "MIDCAP", "ALT", "RWA"];

/// A Derive order's signature lifetime where the configuration does not
/// say: two minutes.
pub const ORDER_LIFETIME_SECS: u64 = 120;

/// How often the Derive session key is checked again where the
/// configuration does not say: five minutes.
pub const KEY_CHECK_SECS: u64 = 300;

/// How long a Derive renewal or new order may wait for budget where the
/// configuration does not say.
pub const MAX_WAIT_SECS: u64 = 5;

/// galata-exec's share of Derive's matching budget where not said.
pub const MATCHING_SHARE: f64 = 0.5;

/// The venue whose settings above are its alone.
pub const DERIVE: &str = "derive-xyz";

fn adopt_after() -> u64 {
    60_000
}

fn warn_days() -> u32 {
    14
}

/// How old galata-exec's heartbeat may be before the guard cancels, where
/// the configuration does not say.
pub const HEARTBEAT_STALE_SECS: u64 = 20;

fn stale_secs() -> u64 {
    HEARTBEAT_STALE_SECS
}

fn cap_share() -> f64 {
    0.9
}

/// The venues galata-exec's configuration takes.
pub const VENUES: [&str; 2] = ["hyperliquid", DERIVE];

/// Why `[exec]` was refused.
#[derive(Debug, Clone, PartialEq, thiserror::Error)]
pub enum ExecConfigError {
    /// No `[exec]` at all, or none for the venue asked.
    #[error("[exec.{0}] is not declared: galata-exec trades nothing there")]
    Absent(String),
    /// Not the shape above.
    #[error("[exec.{venue}]: {detail}")]
    Shape {
        /// Which venue.
        venue: String,
        /// What is wrong.
        detail: String,
    },
    /// A venue galata-exec cannot trade.
    #[error("[exec.{0}]: galata-exec trades {VENUES:?} alone")]
    UnknownVenue(String),
    /// Mainnet without the switch.
    #[error("[exec.{0}] names mainnet and does not set allow_mainnet = true")]
    MainnetNotAllowed(String),
    /// The master is not the ledger's.
    #[error(
        "[exec.{venue}] master `{master}` is not a [ledger.account] on {venue}: galata-exec \
         resolves its sub-accounts through the ledger's bindings"
    )]
    MasterNotLedgers {
        /// Which venue.
        venue: String,
        /// The master named.
        master: String,
    },
    /// An account that is the master itself.
    #[error(
        "[exec.{venue}] accounts names `{alias}`, the master: galata-exec trades sub-accounts alone"
    )]
    TheMaster {
        /// Which venue.
        venue: String,
        /// The alias.
        alias: String,
    },
    /// An account that is not one of the master's sub-account aliases.
    #[error(
        "[exec.{venue}] accounts names `{alias}`, which is not a sub-account alias of `{master}` \
         (`{master}_s<n>`)"
    )]
    NotASub {
        /// Which venue.
        venue: String,
        /// The alias.
        alias: String,
        /// The master.
        master: String,
    },
    /// The shares of one venue's budget above the whole.
    #[error(
        "capture.walk_share {walk}, ledger.ledger_share {ledger} and exec.{venue}.exec_share \
         {exec} sum to {sum}, more than the venue's whole budget"
    )]
    Shares {
        /// Which venue.
        venue: String,
        /// Capture's.
        walk: f64,
        /// The ledger's.
        ledger: f64,
        /// galata-exec's.
        exec: f64,
        /// Their sum.
        sum: f64,
    },
    /// A shared account that is neither the master nor one of its
    /// sub-account aliases.
    #[error(
        "[exec.{venue}] shared names `{alias}`, which is neither `{master}` nor a sub-account \
         alias of it (`{master}_s<n>`)"
    )]
    NotOfMaster {
        /// Which venue.
        venue: String,
        /// The alias.
        alias: String,
        /// The master.
        master: String,
    },
    /// The shared accounts or their clients, refused by their one parser.
    #[error(transparent)]
    Shared(#[from] SharedError),
    /// **The shares of one Derive wallet's budget above the whole**: the
    /// budget is the wallet's, whichever service asks.
    #[error(
        "ledger.ledger_share {ledger}, margin.derive_share {margin} and exec.{venue}.exec_share \
         {exec} sum to {sum}, more than the wallet's whole budget: Derive counts every request \
         of the wallet against one"
    )]
    WalletShares {
        /// Which venue.
        venue: String,
        /// The ledger's.
        ledger: f64,
        /// The margin optimiser's.
        margin: f64,
        /// galata-exec's.
        exec: f64,
        /// Their sum.
        sum: f64,
    },
    /// A value out of its bounds.
    #[error("[exec.{venue}] {field} = {value} is outside {bounds}")]
    Bounds {
        /// Which venue.
        venue: String,
        /// Which field.
        field: &'static str,
        /// As written.
        value: String,
        /// What is allowed.
        bounds: &'static str,
    },
}

impl ExecVenue {
    /// **`[exec.<venue>]` from the deployment's document**, checked against
    /// itself and against the ledger and capture it shares the venue with.
    pub fn from_config(config: &Config, venue: &str) -> Result<ExecVenue, ExecConfigError> {
        let table = config
            .exec
            .as_ref()
            .and_then(|t| t.get(venue))
            .ok_or_else(|| ExecConfigError::Absent(venue.to_string()))?;
        let exec: ExecVenue =
            table
                .clone()
                .try_into()
                .map_err(|e: toml::de::Error| ExecConfigError::Shape {
                    venue: venue.to_string(),
                    detail: e.message().to_string(),
                })?;
        exec.check(venue, config)?;
        Ok(exec)
    }

    fn check(&self, venue: &str, config: &Config) -> Result<(), ExecConfigError> {
        let v = || venue.to_string();
        if !VENUES.contains(&venue) {
            return Err(ExecConfigError::UnknownVenue(v()));
        }
        if self.network == Network::Mainnet && !self.allow_mainnet {
            return Err(ExecConfigError::MainnetNotAllowed(v()));
        }
        let bounds = |field, value: String, bounds| ExecConfigError::Bounds {
            venue: v(),
            field,
            value,
            bounds,
        };
        if !(0.001..=1.0).contains(&self.exec_share) {
            return Err(bounds(
                "exec_share",
                self.exec_share.to_string(),
                "0.001..=1",
            ));
        }
        if !(1..=365).contains(&self.agent_key_warn_days) {
            return Err(bounds(
                "agent_key_warn_days",
                self.agent_key_warn_days.to_string(),
                "1..=365",
            ));
        }
        // Not before a fill and its position have both had time to arrive.
        if self.adopt_after_ms != 0
            && !(crate::window::SETTLE_MS * 2..=3_600_000).contains(&self.adopt_after_ms)
        {
            return Err(bounds(
                "adopt_after_ms",
                self.adopt_after_ms.to_string(),
                "0, or 10000..=3600000",
            ));
        }
        if !(5..=300).contains(&self.heartbeat_stale_secs) {
            return Err(bounds(
                "heartbeat_stale_secs",
                self.heartbeat_stale_secs.to_string(),
                "5..=300",
            ));
        }
        if !(self.action_cap_share > 0.0 && self.action_cap_share <= 1.0) {
            return Err(bounds(
                "action_cap_share",
                self.action_cap_share.to_string(),
                "above 0, at most 1",
            ));
        }
        if self.accounts.is_empty() && self.shared.is_empty() {
            return Err(ExecConfigError::Shape {
                venue: v(),
                detail: "accounts names no sub-account".into(),
            });
        }
        let ledger = config.ledger.as_ref();
        let declared = ledger
            .and_then(|l| l.account.get(&self.master))
            .is_some_and(|a| a.venue == venue);
        if !declared {
            return Err(ExecConfigError::MasterNotLedgers {
                venue: v(),
                master: self.master.clone(),
            });
        }
        let is_sub = |alias: &str| {
            alias
                .strip_prefix(&format!("{}_s", self.master))
                .and_then(|n| n.parse::<u32>().ok())
                .is_some_and(|n| n != 0)
        };
        for alias in &self.accounts {
            if *alias == self.master {
                return Err(ExecConfigError::TheMaster {
                    venue: v(),
                    alias: alias.clone(),
                });
            }
            if !is_sub(alias) {
                return Err(ExecConfigError::NotASub {
                    venue: v(),
                    alias: alias.clone(),
                    master: self.master.clone(),
                });
            }
        }
        // The master is traded only where it is declared shared: never as an
        // algo account, which the loop above refuses by name.
        for alias in &self.shared {
            if *alias != self.master && !is_sub(alias) {
                return Err(ExecConfigError::NotOfMaster {
                    venue: v(),
                    alias: alias.clone(),
                    master: self.master.clone(),
                });
            }
        }
        if venue == DERIVE {
            return self.check_derive(venue, config);
        }
        for (field, set) in [
            ("universes", !self.universes.is_empty()),
            ("order_lifetime_secs", self.order_lifetime_secs.is_some()),
            ("matching_share", self.matching_share.is_some()),
            ("key_check_secs", self.key_check_secs.is_some()),
            ("max_wait_secs", self.max_wait_secs.is_some()),
        ] {
            if set {
                return Err(ExecConfigError::Shape {
                    venue: v(),
                    detail: format!("{field} is Derive's alone"),
                });
            }
        }
        self.shared(venue)?;
        let walk = config.capture.walk_share;
        let ledger_share = ledger.map(|l| l.ledger_share).unwrap_or(0.0);
        let sum = walk + ledger_share + self.exec_share;
        if sum > 1.0 + 1e-9 {
            return Err(ExecConfigError::Shares {
                venue: v(),
                walk,
                ledger: ledger_share,
                exec: self.exec_share,
                sum,
            });
        }
        Ok(())
    }

    /// **Derive's own checks** (`derive-execution`): no shared account, a
    /// guard key of its own, a universe of the venue's for each account and
    /// for none else, a lifetime and a matching share in bounds, and the
    /// wallet's non-matching budget shared with the ledger.
    fn check_derive(&self, venue: &str, config: &Config) -> Result<(), ExecConfigError> {
        let v = || venue.to_string();
        let shape = |detail: String| ExecConfigError::Shape { venue: v(), detail };
        if !self.shared.is_empty() || !self.clients.is_empty() {
            return Err(shape(
                "shared accounts and their clients are Hyperliquid's alone".into(),
            ));
        }
        // design D3: the guard holds a session key of its own, so one key's
        // token never reaches the other's service.
        if self.agent_key_var == self.guard_key_var {
            return Err(shape(format!(
                "guard_key_var names {}, galata-exec's own key: the guard holds a session key \
                 of its own",
                self.guard_key_var
            )));
        }
        for alias in &self.accounts {
            match self.universes.get(alias) {
                None => {
                    return Err(shape(format!(
                        "universes states none for `{alias}`: each account trades the one \
                         universe it states, one of {UNIVERSES:?}"
                    )));
                }
                Some(u) if !UNIVERSES.contains(&u.as_str()) => {
                    return Err(shape(format!(
                        "universes states `{u}` for `{alias}`, which is not one of the venue's \
                         {UNIVERSES:?}"
                    )));
                }
                Some(_) => {}
            }
        }
        if let Some(alias) = self.universes.keys().find(|a| !self.accounts.contains(a)) {
            return Err(shape(format!(
                "universes names `{alias}`, which accounts does not"
            )));
        }
        let lifetime = self.order_lifetime_secs();
        if !(60..=300).contains(&lifetime) {
            return Err(ExecConfigError::Bounds {
                venue: v(),
                field: "order_lifetime_secs",
                value: lifetime.to_string(),
                bounds: "60..=300",
            });
        }
        let every = self.key_check_secs();
        if !(60..=3600).contains(&every) {
            return Err(ExecConfigError::Bounds {
                venue: v(),
                field: "key_check_secs",
                value: every.to_string(),
                bounds: "60..=3600",
            });
        }
        let wait = self.max_wait_secs();
        if !(1..=30).contains(&wait) {
            return Err(ExecConfigError::Bounds {
                venue: v(),
                field: "max_wait_secs",
                value: wait.to_string(),
                bounds: "1..=30",
            });
        }
        let matching = self.matching_share();
        if !(0.01..=1.0).contains(&matching) {
            return Err(ExecConfigError::Bounds {
                venue: v(),
                field: "matching_share",
                value: matching.to_string(),
                bounds: "0.01..=1",
            });
        }
        let ledger = config
            .ledger
            .as_ref()
            .map(|l| l.ledger_share)
            .unwrap_or(0.0);
        let margin = config.margin_derive_share();
        let sum = ledger + margin + self.exec_share;
        if sum > 1.0 + 1e-9 {
            return Err(ExecConfigError::WalletShares {
                venue: v(),
                ledger,
                margin,
                exec: self.exec_share,
                sum,
            });
        }
        Ok(())
    }

    /// An account's risk universe, where its venue states one.
    pub fn universe_of(&self, alias: &str) -> Option<&str> {
        self.universes.get(alias).map(String::as_str)
    }

    /// How long an order's signature lives, in seconds.
    pub fn order_lifetime_secs(&self) -> u64 {
        self.order_lifetime_secs.unwrap_or(ORDER_LIFETIME_SECS)
    }

    /// How often the session key is checked again, in seconds.
    pub fn key_check_secs(&self) -> u64 {
        self.key_check_secs.unwrap_or(KEY_CHECK_SECS)
    }

    /// How long a renewal or a new order may wait for budget, in seconds.
    pub fn max_wait_secs(&self) -> u64 {
        self.max_wait_secs.unwrap_or(MAX_WAIT_SECS)
    }

    /// galata-exec's share of the wallet's matching budget.
    pub fn matching_share(&self) -> f64 {
        self.matching_share.unwrap_or(MATCHING_SHARE)
    }

    /// **The shared accounts and their clients**, as `galata_wire::shared`
    /// reads them: the answer galata-markets derives from the same document.
    pub fn shared(&self, venue: &str) -> Result<Shared, SharedError> {
        Shared::resolve(venue, &self.accounts, &self.shared, &self.clients)
    }

    /// Whether `alias` is the master itself: signed for with no vault.
    pub fn is_master(&self, alias: &str) -> bool {
        alias == self.master
    }

    /// Every account galata-exec trades: the algo accounts, then the shared.
    pub fn every_account(&self) -> Vec<String> {
        self.accounts.iter().chain(&self.shared).cloned().collect()
    }

    /// The master's address variable, from the ledger's declaration.
    pub fn master_address_var(&self, config: &Config) -> Option<String> {
        config
            .ledger
            .as_ref()?
            .account
            .get(&self.master)
            .map(|a| a.address_var.clone())
    }
}

/// Every venue `[exec]` declares, each checked.
pub fn all(config: &Config) -> Result<BTreeMap<String, ExecVenue>, ExecConfigError> {
    let mut out = BTreeMap::new();
    for venue in config.exec.iter().flat_map(|t| t.keys()) {
        out.insert(venue.clone(), ExecVenue::from_config(config, venue)?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_datawatch::config::Adapters;

    struct Any;
    impl Adapters for Any {
        fn supplies(&self, _: &str, _: galata_wire::Series) -> bool {
            true
        }
        fn known(&self, _: &str) -> bool {
            true
        }
        fn known_names(&self) -> Vec<&'static str> {
            vec!["hyperliquid"]
        }
    }

    /// The committed configuration, with a ledger declared as a machine's
    /// overlay would.
    const LEDGER: &str = r#"
[ledger]
root = "var/ledger"
snapshot_secs = 300
discover_secs = 600
ledger_share = 0.25
fingerprint_key_var = "FP"

[ledger.account.acct]
venue = "hyperliquid"
address_var = "ADDR_MAIN"
dexes = [""]
"#;

    fn exec(extra: &str) -> Result<ExecVenue, ExecConfigError> {
        let committed = include_str!("../../../config/datawatch.toml");
        let doc = format!("{committed}\n{LEDGER}\n[exec.hyperliquid]\n{extra}");
        let config = Config::load_from_str(
            &doc,
            galata_datawatch::config::Origin::File("test".into()),
            &Any,
        )
        .expect("the document loads");
        ExecVenue::from_config(&config, "hyperliquid")
    }

    const GOOD: &str = r#"
network = "mainnet"
allow_mainnet = true
master = "acct"
accounts = ["acct_s1"]
agent_key_var = "EXEC_KEY"
exec_share = 0.25
guard_key_var = "GUARD_KEY"
"#;

    #[test]
    fn a_whole_table_loads_with_its_defaults() {
        let e = exec(GOOD).unwrap();
        assert!(!e.journal_placements);
        assert!(
            exec(&format!("{GOOD}journal_placements = true\n"))
                .unwrap()
                .journal_placements
        );
        assert_eq!(e.network, Network::Mainnet);
        assert_eq!(e.accounts, vec!["acct_s1"]);
        assert_eq!(e.agent_key_warn_days, 14);
        assert_eq!(e.heartbeat_stale_secs, 20);
        assert_eq!(e.action_cap_share, 0.9);
        assert_eq!(e.adopt_after_ms, 60_000, "adoption is on where not set");
    }

    #[test]
    fn the_adoption_grace_is_zero_or_longer_than_the_settling_time() {
        let with = |v: &str| exec(&format!("{GOOD}adopt_after_ms = {v}\n"));
        assert_eq!(with("0").unwrap().adopt_after_ms, 0, "off");
        assert_eq!(with("120000").unwrap().adopt_after_ms, 120_000);
        for refused in ["1", "5000", "9999", "3600001"] {
            let error = with(refused).unwrap_err().to_string();
            assert!(error.contains("adopt_after_ms"), "{error}");
        }
    }

    #[test]
    fn mainnet_needs_its_switch() {
        let e = exec(&GOOD.replace("allow_mainnet = true\n", "")).unwrap_err();
        assert!(e.to_string().contains("allow_mainnet"), "{e}");
    }

    #[test]
    fn the_master_and_a_non_sub_are_refused() {
        let e = exec(&GOOD.replace(r#"["acct_s1"]"#, r#"["acct"]"#)).unwrap_err();
        assert!(matches!(e, ExecConfigError::TheMaster { .. }), "{e}");
        let e = exec(&GOOD.replace(r#"["acct_s1"]"#, r#"["other"]"#)).unwrap_err();
        assert!(matches!(e, ExecConfigError::NotASub { .. }), "{e}");
        let e = exec(&GOOD.replace(r#"master = "acct""#, r#"master = "nope""#)).unwrap_err();
        assert!(matches!(e, ExecConfigError::MasterNotLedgers { .. }), "{e}");
    }

    /// The two new keys, as a machine's overlay would add them.
    const SHARED: &str = r#"shared = ["acct"]

[exec.hyperliquid.clients.mcp]
accounts = ["acct"]
order_usd = "1000"
instrument_usd = "5000"
price_band_pct = 5
orders_per_minute = 10
"#;

    #[test]
    fn neither_new_key_loads_exactly_as_before() {
        let e = exec(GOOD).unwrap();
        assert!(e.shared.is_empty());
        assert!(e.clients.is_empty());
        assert_eq!(e.shared("hyperliquid"), Ok(Shared::default()));
        assert_eq!(e.every_account(), vec!["acct_s1"]);
        // Still refused: no account at all.
        let e = exec(&GOOD.replace(r#"["acct_s1"]"#, "[]")).unwrap_err();
        assert!(
            e.to_string().contains("accounts names no sub-account"),
            "{e}"
        );
    }

    #[test]
    fn the_master_under_shared_loads_and_under_accounts_is_still_refused() {
        let e = exec(&format!("{GOOD}{SHARED}")).unwrap();
        assert_eq!(e.accounts, vec!["acct_s1"]);
        assert_eq!(e.shared, vec!["acct"]);
        assert!(e.is_master("acct") && !e.is_master("acct_s1"));
        assert_eq!(e.every_account(), vec!["acct_s1", "acct"]);
        let shared = e.shared("hyperliquid").unwrap();
        assert!(shared.is_shared("acct") && !shared.is_shared("acct_s1"));
        let rules = shared.rules("mcp", "acct").unwrap();
        assert_eq!(rules.orders_per_minute, 10);
        assert_eq!(
            rules.limits.order_usd,
            Some(rust_decimal::Decimal::from(1000))
        );
        // The master is never an algo account, shared or not.
        let both = format!("{GOOD}{SHARED}").replace(r#"["acct_s1"]"#, r#"["acct"]"#);
        let e = exec(&both).unwrap_err();
        assert!(matches!(e, ExecConfigError::TheMaster { .. }), "{e}");
        // A shared account may be the only kind declared.
        let only = format!("{GOOD}{SHARED}").replace(r#"["acct_s1"]"#, "[]");
        assert!(exec(&only).unwrap().accounts.is_empty());
        // A shared sub-account is the master's.
        let sub = format!("{GOOD}{SHARED}").replace(r#""acct"]"#, r#""acct_s2"]"#);
        assert_eq!(exec(&sub).unwrap().shared, vec!["acct_s2"]);
    }

    #[test]
    fn an_alias_in_both_lists_is_refused_by_name() {
        let both = format!("{GOOD}{SHARED}")
            .replace(r#"shared = ["acct"]"#, r#"shared = ["acct", "acct_s1"]"#);
        let e = exec(&both).unwrap_err();
        assert!(
            matches!(&e, ExecConfigError::Shared(SharedError::InBoth { alias, .. }) if alias == "acct_s1"),
            "{e}"
        );
        assert!(e.to_string().contains("`acct_s1`"), "{e}");
    }

    #[test]
    fn a_shared_account_that_is_not_the_masters_is_refused() {
        let other = format!("{GOOD}{SHARED}").replace(r#""acct"]"#, r#""other"]"#);
        let e = exec(&other).unwrap_err();
        assert!(matches!(e, ExecConfigError::NotOfMaster { .. }), "{e}");
    }

    #[test]
    fn a_client_named_for_an_account_that_is_not_shared_is_refused() {
        let algo = format!("{GOOD}{SHARED}")
            .replace(r#"accounts = ["acct"]"#, r#"accounts = ["acct_s1"]"#);
        let e = exec(&algo).unwrap_err();
        assert!(
            matches!(&e, ExecConfigError::Shared(SharedError::NotShared { alias, .. }) if alias == "acct_s1"),
            "{e}"
        );
        // A client with no shared account declared at all.
        let none = format!("{GOOD}{SHARED}").replace("shared = [\"acct\"]\n", "");
        let e = exec(&none).unwrap_err();
        assert!(
            matches!(e, ExecConfigError::Shared(SharedError::NotShared { .. })),
            "{e}"
        );
    }

    #[test]
    fn a_malformed_limit_and_an_unknown_client_key_are_refused_naming_them() {
        let bad =
            format!("{GOOD}{SHARED}").replace(r#"order_usd = "1000""#, r#"order_usd = "lots""#);
        let e = exec(&bad).unwrap_err();
        assert!(
            e.to_string().contains("order_usd") && e.to_string().contains("lots"),
            "{e}"
        );
        let number = format!("{GOOD}{SHARED}").replace(r#"order_usd = "1000""#, "order_usd = 1000");
        assert!(exec(&number).is_err(), "money is text");
        let unknown = format!("{GOOD}{SHARED}gross_usd = \"1\"\n");
        let e = exec(&unknown).unwrap_err();
        assert!(e.to_string().contains("gross_usd"), "{e}");
        let stranger = format!("{GOOD}{SHARED}").replace("clients.mcp", "clients.watcher");
        let e = exec(&stranger).unwrap_err();
        assert!(
            e.to_string().contains("not a client granted real orders"),
            "{e}"
        );
    }

    #[test]
    fn shares_past_the_whole_budget_are_refused_naming_all_three() {
        let e = exec(&GOOD.replace("exec_share = 0.25", "exec_share = 0.6")).unwrap_err();
        let text = e.to_string();
        for part in ["0.25", "0.6", "1.1"] {
            assert!(text.contains(part), "{text}");
        }
    }

    #[test]
    fn an_unknown_key_is_refused() {
        assert!(exec(&format!("{GOOD}surprise = 1\n")).is_err());
    }

    #[test]
    fn one_api_wallet_may_sign_for_galata_exec_and_the_guard() {
        // The owner's decision (2026-12-03): one API wallet for both. Each
        // program takes its nonces from the clock, so the two collide only
        // within one millisecond, and the guard signs only once galata-exec's
        // heartbeat has stopped; a collision is one refused request.
        let one = exec(&GOOD.replace(
            r#"guard_key_var = "GUARD_KEY""#,
            r#"guard_key_var = "EXEC_KEY""#,
        ))
        .unwrap();
        assert_eq!(one.agent_key_var, one.guard_key_var);
    }

    // ---- Derive (add-derive-algo-execution) --------------------------------

    const DERIVE_LEDGER: &str = r#"
[ledger.account.purse]
venue = "derive-xyz"
address_var = "WALLET"
session_key_var = "LEDGER_KEY"
market = "mainnet"
"#;

    fn derive(extra: &str) -> Result<ExecVenue, ExecConfigError> {
        let committed = include_str!("../../../config/datawatch.toml");
        let doc = format!("{committed}\n{LEDGER}\n{DERIVE_LEDGER}\n[exec.derive-xyz]\n{extra}");
        let config = Config::load_from_str(
            &doc,
            galata_datawatch::config::Origin::File("test".into()),
            &Any,
        )
        .expect("the document loads");
        ExecVenue::from_config(&config, DERIVE)
    }

    const DERIVE_GOOD: &str = r#"
network = "mainnet"
allow_mainnet = true
master = "purse"
accounts = ["purse_s4", "purse_s5"]
universes = { purse_s4 = "PRIME", purse_s5 = "RWA" }
agent_key_var = "EXEC_KEY"
exec_share = 0.5
guard_key_var = "GUARD_KEY"
"#;

    #[test]
    fn a_derive_table_states_each_accounts_universe_and_takes_its_defaults() {
        let e = derive(DERIVE_GOOD).unwrap();
        assert_eq!(e.universe_of("purse_s4"), Some("PRIME"));
        assert_eq!(e.universe_of("purse_s5"), Some("RWA"));
        assert_eq!(e.order_lifetime_secs(), 120);
        assert_eq!(e.key_check_secs(), 300);
        assert_eq!(e.max_wait_secs(), 5);
        assert_eq!(e.matching_share(), 0.5);
        let e = derive(&format!(
            "{DERIVE_GOOD}order_lifetime_secs = 300\nmatching_share = 0.3\n"
        ))
        .unwrap();
        assert_eq!((e.order_lifetime_secs(), e.matching_share()), (300, 0.3));
    }

    #[test]
    fn a_derive_table_is_refused_by_name_for_each_fault() {
        let refused = |doc: &str| derive(doc).unwrap_err().to_string();
        let without_universes = DERIVE_GOOD.replace(
            "universes = { purse_s4 = \"PRIME\", purse_s5 = \"RWA\" }\n",
            "universes = { purse_s4 = \"PRIME\" }\n",
        );
        assert!(refused(&without_universes).contains("purse_s5"));
        // derive-execution, "A universe the venue does not name".
        let crypto = DERIVE_GOOD.replace("\"RWA\"", "\"crypto\"");
        let why = refused(&crypto);
        assert!(
            ["crypto", "purse_s5", "PRIME", "MIDCAP", "ALT", "RWA"]
                .iter()
                .all(|w| why.contains(w)),
            "{why}"
        );
        let stray = DERIVE_GOOD.replace(
            "purse_s5 = \"RWA\"",
            "purse_s5 = \"RWA\", purse_s9 = \"ALT\"",
        );
        assert!(refused(&stray).contains("purse_s9"));
        // design D3: the guard's key is its own.
        let one_key = DERIVE_GOOD.replace("\"GUARD_KEY\"", "\"EXEC_KEY\"");
        let why = refused(&one_key);
        assert!(
            why.contains("guard_key_var") && why.contains("of its own"),
            "{why}"
        );
        // derive-execution, "A configured module address": no setting names
        // a module; the compiled-in trade module is the only one signed for.
        let why = refused(&format!(
            "{DERIVE_GOOD}trade_module = \"0x87F2863866D85E3192a35A73b388BD625D83f2be\"\n"
        ));
        assert!(why.contains("trade_module"), "{why}");
        // derive-execution, "A lifetime too long".
        let why = refused(&format!("{DERIVE_GOOD}order_lifetime_secs = 600\n"));
        assert!(
            why.contains("order_lifetime_secs") && why.contains("600") && why.contains("60..=300"),
            "{why}"
        );
        assert!(refused(&format!("{DERIVE_GOOD}order_lifetime_secs = 30\n")).contains("60..=300"));
        assert!(refused(&format!("{DERIVE_GOOD}matching_share = 0\n")).contains("matching_share"));
        assert!(refused(&format!("{DERIVE_GOOD}key_check_secs = 10\n")).contains("key_check_secs"));
        assert!(refused(&format!("{DERIVE_GOOD}max_wait_secs = 60\n")).contains("1..=30"));
        // The wallet's budget: the ledger's 0.25 and 0.8 is more than the whole.
        let greedy = DERIVE_GOOD.replace("exec_share = 0.5", "exec_share = 0.8");
        let why = refused(&greedy);
        assert!(
            why.contains("ledger_share") && why.contains("wallet"),
            "{why}"
        );
        // derive-execution, "Shares above the wallet's budget": the ledger's
        // and margin's 0.4 each and galata-exec's 0.3, named with their sum.
        let with = |ledger_share: &str, exec: &str| {
            let committed = include_str!("../../../config/datawatch.toml");
            let ledger = LEDGER.replace("ledger_share = 0.25", ledger_share);
            let table = DERIVE_GOOD.replace("exec_share = 0.5", exec);
            let doc = format!(
                "{committed}\n{ledger}\n{DERIVE_LEDGER}\n[exec.derive-xyz]\n{table}\n\
                 [margin]\nderive_share = 0.4\n"
            );
            let config = Config::load_from_str(
                &doc,
                galata_datawatch::config::Origin::File("test".into()),
                &Any,
            )
            .expect("the document loads");
            ExecVenue::from_config(&config, DERIVE)
        };
        let why = with("ledger_share = 0.4", "exec_share = 0.3")
            .unwrap_err()
            .to_string();
        assert!(
            [
                "ledger_share 0.4",
                "derive_share 0.4",
                "exec_share 0.3",
                "sum to 1.1"
            ]
            .iter()
            .all(|w| why.contains(w)),
            "{why}"
        );
        assert!(with("ledger_share = 0.3", "exec_share = 0.3").is_ok());
        // An optimiser stating no share takes its default, 0.2.
        let defaulted = DERIVE_GOOD.replace("exec_share = 0.5", "exec_share = 0.6");
        let why = refused(&format!("{defaulted}\n[margin]\nsession_key_var = \"X\"\n"));
        assert!(why.contains("derive_share 0.2"), "{why}");
        assert!(refused(&format!("{DERIVE_GOOD}shared = [\"purse\"]\n")).contains("Hyperliquid"));
        let mainnet_without_switch = DERIVE_GOOD.replace("allow_mainnet = true\n", "");
        assert!(matches!(
            derive(&mainnet_without_switch),
            Err(ExecConfigError::MainnetNotAllowed(_))
        ));
    }

    #[test]
    fn derives_fields_are_refused_on_hyperliquid() {
        for field in [
            "universes = { acct_s1 = \"PRIME\" }",
            "order_lifetime_secs = 120",
            "matching_share = 0.5",
            "key_check_secs = 300",
            "max_wait_secs = 5",
        ] {
            let why = exec(&format!("{GOOD}{field}\n")).unwrap_err().to_string();
            assert!(why.contains("Derive's alone"), "{field}: {why}");
        }
    }
}
