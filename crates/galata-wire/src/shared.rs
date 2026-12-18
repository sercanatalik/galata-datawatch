//! **Shared accounts and the clients that place on them**
//! (`shared-account-orders`), as `[exec.<venue>]` declares them.
//!
//! ```toml
//! [exec.hyperliquid]
//! accounts = ["acct_s1"]         # algo accounts: galata-exec owns every order there
//! shared   = ["acct"]            # shared accounts: the owner also trades them by hand
//!
//! [exec.hyperliquid.clients.mcp]
//! accounts = ["acct"]            # shared accounts alone
//! order_usd = "..."              # each a positive decimal, as text
//! instrument_usd = "..."
//! price_band_pct = 5             # a whole number, or a decimal as text
//! orders_per_minute = 10
//! ```
//!
//! **One parser, here**, because two services read these keys: galata-markets
//! checks a client's order before it publishes it, and galata-exec checks it
//! again before it signs. Each hands this module what its document states and
//! takes the same answer back, so they cannot disagree on a limit.
//!
//! An account is an algo account or a shared one for a whole run, never both:
//! every behaviour on it follows from its kind.

use std::collections::{BTreeMap, BTreeSet};

use serde::Deserialize;

use crate::Num;
use crate::client_id;
use crate::exec::checks::ClientLimits;

/// A whole number, or a decimal as text: never a float.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Written {
    /// `5`
    Whole(u32),
    /// `"2.5"`
    Text(String),
}

/// `[exec.<venue>.clients.<name>]`, as written.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClientTable {
    /// The shared accounts the client may place on, by alias.
    pub accounts: Vec<String>,
    /// The most one order may be worth, in US dollars, as decimal text.
    /// Left out, the client places nothing.
    #[serde(default)]
    pub order_usd: Option<String>,
    /// The most the account's position in one instrument may be worth after
    /// an order of the client's, in US dollars, as decimal text. Left out,
    /// the client places nothing.
    #[serde(default)]
    pub instrument_usd: Option<String>,
    /// **The most one TWAP order may be worth** at the newest mid, in US
    /// dollars, as decimal text (`twap-orders`). Left out, the client places
    /// no TWAP; its other orders are taken as before.
    #[serde(default)]
    pub twap_usd: Option<String>,
    /// How far through the mid a price may be, in percent.
    pub price_band_pct: Written,
    /// The placements and amendments taken in a rolling minute.
    pub orders_per_minute: u32,
}

/// A client's rules on a venue, checked.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientRules {
    /// The client's number, for its orders' client ids.
    pub number: u16,
    /// The shared accounts it may place on.
    pub accounts: BTreeSet<String>,
    /// Its limits, each stated or missing.
    pub limits: ClientLimits,
    /// How far through the mid a price may be, in percent.
    pub price_band_pct: Num,
    /// The placements and amendments taken in a rolling minute.
    pub orders_per_minute: u32,
}

/// **One venue's shared accounts and their clients**, checked.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Shared {
    /// The shared accounts, by alias.
    pub accounts: BTreeSet<String>,
    /// Each client's rules, by its name.
    pub clients: BTreeMap<String, ClientRules>,
}

/// Why a venue's shared accounts or clients were refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SharedError {
    /// Not an alias.
    #[error("[exec.{venue}] {list} holds {alias:?}, which is not an alias")]
    NotAnAlias {
        /// Which venue.
        venue: String,
        /// Which list.
        list: String,
        /// As written.
        alias: String,
    },
    /// One alias under both kinds.
    #[error(
        "[exec.{venue}] names `{alias}` under both accounts and shared: an account is an algo \
         account or a shared one, never both"
    )]
    InBoth {
        /// Which venue.
        venue: String,
        /// The alias.
        alias: String,
    },
    /// A client that is not granted real orders.
    #[error(
        "[exec.{venue}.clients.{client}]: `{client}` is not a client granted real orders \
         ({granted:?})"
    )]
    NotGranted {
        /// Which venue.
        venue: String,
        /// The client named.
        client: String,
        /// The clients that are.
        granted: Vec<&'static str>,
    },
    /// A client named for an account that is not shared.
    #[error(
        "[exec.{venue}.clients.{client}] accounts names `{alias}`, which [exec.{venue}] shared \
         does not: a client places on shared accounts alone"
    )]
    NotShared {
        /// Which venue.
        venue: String,
        /// The client.
        client: String,
        /// The alias.
        alias: String,
    },
    /// A figure that is not a positive decimal.
    #[error("[exec.{venue}.clients.{client}] {field} = {value:?} is not {wants}")]
    Figure {
        /// Which venue.
        venue: String,
        /// The client.
        client: String,
        /// Which key.
        field: &'static str,
        /// As written.
        value: String,
        /// What is taken.
        wants: &'static str,
    },
}

/// Whether `alias` is spelled as an account alias is: the ledger's rule.
fn is_alias(alias: &str) -> bool {
    !alias.is_empty()
        && alias.len() <= crate::MAX_TOKEN
        && alias
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
}

impl Shared {
    /// **A venue's shared accounts and clients from what its table states**:
    /// `accounts`, `shared` and `clients`. Refused, naming the key, where an
    /// alias is under both lists, a client is not one granted real orders or
    /// names an account that is not shared, or a figure is not positive.
    pub fn resolve(
        venue: &str,
        algo_accounts: &[String],
        shared: &[String],
        clients: &BTreeMap<String, ClientTable>,
    ) -> Result<Shared, SharedError> {
        let v = || venue.to_string();
        let mut accounts = BTreeSet::new();
        for alias in shared {
            if !is_alias(alias) {
                return Err(SharedError::NotAnAlias {
                    venue: v(),
                    list: "shared".into(),
                    alias: alias.clone(),
                });
            }
            if algo_accounts.contains(alias) {
                return Err(SharedError::InBoth {
                    venue: v(),
                    alias: alias.clone(),
                });
            }
            accounts.insert(alias.clone());
        }
        let mut out = BTreeMap::new();
        for (name, table) in clients {
            let Some(number) = client_id::number_of(name) else {
                return Err(SharedError::NotGranted {
                    venue: v(),
                    client: name.clone(),
                    granted: client_id::ORDER_CLIENTS.iter().map(|(n, _)| *n).collect(),
                });
            };
            for alias in &table.accounts {
                if !accounts.contains(alias) {
                    return Err(SharedError::NotShared {
                        venue: v(),
                        client: name.clone(),
                        alias: alias.clone(),
                    });
                }
            }
            let figure = |field: &'static str, value: &str, wants: &'static str| {
                value
                    .parse::<Num>()
                    .ok()
                    .filter(|n| n.is_sign_positive() && !n.is_zero())
                    .ok_or_else(|| SharedError::Figure {
                        venue: v(),
                        client: name.clone(),
                        field,
                        value: value.to_string(),
                        wants,
                    })
            };
            let usd = |field: &'static str, value: &Option<String>| {
                value
                    .as_deref()
                    .map(|text| figure(field, text, "a positive decimal, as text"))
                    .transpose()
            };
            let band = match &table.price_band_pct {
                Written::Whole(n) => n.to_string(),
                Written::Text(text) => text.clone(),
            };
            let price_band_pct = figure("price_band_pct", &band, "a positive percentage")?;
            if table.orders_per_minute == 0 {
                return Err(SharedError::Figure {
                    venue: v(),
                    client: name.clone(),
                    field: "orders_per_minute",
                    value: "0".into(),
                    wants: "at least 1",
                });
            }
            out.insert(
                name.clone(),
                ClientRules {
                    number,
                    accounts: table.accounts.iter().cloned().collect(),
                    limits: ClientLimits {
                        order_usd: usd("order_usd", &table.order_usd)?,
                        instrument_usd: usd("instrument_usd", &table.instrument_usd)?,
                        twap_usd: usd("twap_usd", &table.twap_usd)?,
                    },
                    price_band_pct,
                    orders_per_minute: table.orders_per_minute,
                },
            );
        }
        Ok(Shared {
            accounts,
            clients: out,
        })
    }

    /// Whether `alias` is a shared account.
    pub fn is_shared(&self, alias: &str) -> bool {
        self.accounts.contains(alias)
    }

    /// The rules of `client` on `alias`, where it is named for it.
    pub fn rules(&self, client: &str, alias: &str) -> Option<&ClientRules> {
        self.clients
            .get(client)
            .filter(|rules| rules.accounts.contains(alias))
    }

    /// Whether a client's number is one named here: what "a number galata
    /// knows" means for a client order's id.
    pub fn knows_client(&self, number: u16) -> bool {
        self.clients.values().any(|rules| rules.number == number)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn table(accounts: &[&str]) -> ClientTable {
        ClientTable {
            accounts: accounts.iter().map(|a| a.to_string()).collect(),
            order_usd: Some("1000".into()),
            instrument_usd: Some("5000".into()),
            twap_usd: None,
            price_band_pct: Written::Whole(5),
            orders_per_minute: 10,
        }
    }

    fn names(all: &[&str]) -> Vec<String> {
        all.iter().map(|a| a.to_string()).collect()
    }

    fn mcp(table: ClientTable) -> BTreeMap<String, ClientTable> {
        BTreeMap::from([("mcp".to_string(), table)])
    }

    #[test]
    fn a_shared_account_and_its_client_resolve() {
        let s = Shared::resolve(
            "hyperliquid",
            &names(&["acct_s1"]),
            &names(&["acct"]),
            &mcp(table(&["acct"])),
        )
        .unwrap();
        assert!(s.is_shared("acct"));
        assert!(!s.is_shared("acct_s1"));
        let rules = s.rules("mcp", "acct").unwrap();
        assert_eq!(rules.number, 1);
        assert_eq!(rules.limits.order_usd, Some(Num::from_str("1000").unwrap()));
        assert_eq!(
            rules.limits.instrument_usd,
            Some(Num::from_str("5000").unwrap())
        );
        assert_eq!(rules.price_band_pct, Num::from(5));
        assert_eq!(rules.orders_per_minute, 10);
        assert!(s.rules("mcp", "acct_s1").is_none());
        assert!(s.rules("operator", "acct").is_none());
        assert!(s.knows_client(1));
        assert!(!s.knows_client(2));
    }

    #[test]
    fn the_telegram_apps_table_resolves_as_any_clients_does() {
        // add-telegram-app: `telegram` places on the shared accounts named
        // for it, under its own number, and on no algo account.
        let clients = BTreeMap::from([("telegram".to_string(), table(&["acct"]))]);
        let s = Shared::resolve(
            "hyperliquid",
            &names(&["acct_s1"]),
            &names(&["acct"]),
            &clients,
        )
        .unwrap();
        let rules = s.rules("telegram", "acct").unwrap();
        assert_eq!(rules.number, 3);
        assert_eq!(rules.price_band_pct, Num::from(5));
        assert!(s.rules("telegram", "acct_s1").is_none());
        assert!(s.knows_client(3));
        let on_algo = BTreeMap::from([("telegram".to_string(), table(&["acct_s1"]))]);
        assert!(
            Shared::resolve(
                "hyperliquid",
                &names(&["acct_s1"]),
                &names(&["acct"]),
                &on_algo
            )
            .is_err()
        );
    }

    #[test]
    fn neither_key_is_no_shared_account_and_no_client() {
        let s = Shared::resolve("hyperliquid", &names(&["acct_s1"]), &[], &BTreeMap::new());
        assert_eq!(s, Ok(Shared::default()));
    }

    #[test]
    fn an_alias_under_both_lists_is_refused_by_name() {
        let e = Shared::resolve(
            "hyperliquid",
            &names(&["acct_s1", "acct_s2"]),
            &names(&["acct", "acct_s2"]),
            &BTreeMap::new(),
        )
        .unwrap_err();
        assert_eq!(
            e,
            SharedError::InBoth {
                venue: "hyperliquid".into(),
                alias: "acct_s2".into()
            }
        );
        assert!(e.to_string().contains("`acct_s2`"), "{e}");
    }

    #[test]
    fn a_client_named_for_an_account_that_is_not_shared_is_refused() {
        let e = Shared::resolve(
            "hyperliquid",
            &names(&["acct_s1"]),
            &names(&["acct"]),
            &mcp(table(&["acct", "acct_s1"])),
        )
        .unwrap_err();
        assert!(
            matches!(&e, SharedError::NotShared { alias, .. } if alias == "acct_s1"),
            "{e}"
        );
        // With no shared account at all, a client can be named for none.
        let e = Shared::resolve("hyperliquid", &[], &[], &mcp(table(&["acct"]))).unwrap_err();
        assert!(matches!(e, SharedError::NotShared { .. }), "{e}");
        assert!(Shared::resolve("hyperliquid", &[], &[], &mcp(table(&[]))).is_ok());
    }

    #[test]
    fn a_client_that_is_not_granted_real_orders_is_refused() {
        let clients = BTreeMap::from([("watcher".to_string(), table(&["acct"]))]);
        let e = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &clients).unwrap_err();
        assert!(
            e.to_string().contains("`watcher` is not a client granted"),
            "{e}"
        );
    }

    #[test]
    fn a_malformed_figure_is_refused_naming_it_and_a_missing_limit_is_not() {
        for (field, bad) in [("order_usd", "abc"), ("instrument_usd", "-5")] {
            let mut t = table(&["acct"]);
            match field {
                "order_usd" => t.order_usd = Some(bad.into()),
                _ => t.instrument_usd = Some(bad.into()),
            }
            let e = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap_err();
            let text = e.to_string();
            assert!(text.contains(field) && text.contains(bad), "{text}");
            assert!(text.contains("[exec.hyperliquid.clients.mcp]"), "{text}");
        }
        let mut t = table(&["acct"]);
        t.order_usd = Some("0".into());
        assert!(Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).is_err());
        let mut t = table(&["acct"]);
        t.price_band_pct = Written::Text("0".into());
        let e = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap_err();
        assert!(e.to_string().contains("price_band_pct"), "{e}");
        let mut t = table(&["acct"]);
        t.orders_per_minute = 0;
        let e = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap_err();
        assert!(e.to_string().contains("orders_per_minute"), "{e}");
        // A limit left out loads: the checks then refuse each order, naming it.
        let mut t = table(&["acct"]);
        t.instrument_usd = None;
        let s = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap();
        let limits = s.rules("mcp", "acct").unwrap().limits;
        assert!(limits.order_usd.is_some() && limits.instrument_usd.is_none());
    }

    #[test]
    fn the_twap_limit_is_optional_and_checked_when_stated() {
        // Left out: loads, and no TWAP is taken (the checks say so).
        let s = Shared::resolve(
            "hyperliquid",
            &[],
            &names(&["acct"]),
            &mcp(table(&["acct"])),
        )
        .unwrap();
        assert_eq!(s.rules("mcp", "acct").unwrap().limits.twap_usd, None);
        // Stated: read as a positive decimal.
        let mut t = table(&["acct"]);
        t.twap_usd = Some("50000".into());
        let s = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap();
        assert_eq!(
            s.rules("mcp", "acct").unwrap().limits.twap_usd,
            Some(Num::from_str("50000").unwrap())
        );
        // Not one: refused, naming it.
        for bad in ["abc", "-5", "0"] {
            let mut t = table(&["acct"]);
            t.twap_usd = Some(bad.into());
            let e = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap_err();
            assert!(e.to_string().contains("twap_usd"), "{bad}: {e}");
        }
    }

    #[test]
    fn the_band_is_a_whole_number_or_decimal_text() {
        let mut t = table(&["acct"]);
        t.price_band_pct = Written::Text("2.5".into());
        let s = Shared::resolve("hyperliquid", &[], &names(&["acct"]), &mcp(t)).unwrap();
        assert_eq!(
            s.rules("mcp", "acct").unwrap().price_band_pct,
            Num::from_str("2.5").unwrap()
        );
        let read: ClientTable = serde_json::from_value(serde_json::json!({
            "accounts": ["acct"], "price_band_pct": 5, "orders_per_minute": 10
        }))
        .unwrap();
        assert_eq!(read.price_band_pct, Written::Whole(5));
        assert_eq!(read.order_usd, None);
        // An unknown key is refused, as every table of the document is.
        assert!(
            serde_json::from_value::<ClientTable>(serde_json::json!({
                "accounts": [], "price_band_pct": 5, "orders_per_minute": 10, "gross_usd": "1"
            }))
            .is_err()
        );
    }

    #[test]
    fn what_is_not_an_alias_is_refused() {
        let e = Shared::resolve("hyperliquid", &[], &names(&["0xabc def"]), &BTreeMap::new())
            .unwrap_err();
        assert!(matches!(e, SharedError::NotAnAlias { .. }), "{e}");
    }
}
