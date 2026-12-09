//! **What both binaries share**: the request budget, the status files, and
//! starting against the deployment's document.

use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use galata_datawatch::config::{Config, SecretSource};
use galata_datawatch::ledger::accounts::{Bindings, FingerprintKey};
use galata_wire::Account;
use serde::Serialize;
use serde_json::Value;

use crate::accounts::{self, Resolved};
use crate::config::ExecVenue;
use crate::exec::Assets;
use crate::sign::{Address, ApiKey};
use crate::venue::{Venue, VenueError};

/// The venue's stated budget, in request weight per minute per IP
/// (Hyperliquid's rate limits).
pub const WEIGHT_PER_MINUTE: f64 = 1_200.0;

/// **A venue metered to a share of its budget** (`execution-gateway`,
/// "Its share of the venue budget is declared"): each request waits until its
/// weight fits in the rolling minute.
pub struct Metered<V> {
    inner: V,
    allowance: f64,
    spent: Mutex<Vec<(Instant, f64)>>,
}

impl<V: Venue> Metered<V> {
    /// `inner`, held to `share` of the budget.
    pub fn new(inner: V, share: f64) -> Metered<V> {
        Metered {
            inner,
            allowance: WEIGHT_PER_MINUTE * share,
            spent: Mutex::new(Vec::new()),
        }
    }

    async fn take(&self, weight: f64) {
        loop {
            let wait = {
                let mut spent = self.spent.lock().unwrap_or_else(|p| p.into_inner());
                let now = Instant::now();
                spent.retain(|(at, _)| now.duration_since(*at) < Duration::from_secs(60));
                let used: f64 = spent.iter().map(|(_, w)| w).sum();
                if used + weight <= self.allowance || spent.is_empty() {
                    spent.push((now, weight));
                    None
                } else {
                    Some(Duration::from_secs(60) - now.duration_since(spent[0].0))
                }
            };
            match wait {
                None => return,
                Some(d) => tokio::time::sleep(d).await,
            }
        }
    }
}

/// An info request's weight, as Hyperliquid states them: 2 for the light
/// reads, 20 for the rest.
fn info_weight(body: &Value) -> f64 {
    match body["type"].as_str() {
        Some(
            "l2Book"
            | "allMids"
            | "clearinghouseState"
            | "orderStatus"
            | "spotClearinghouseState"
            | "exchangeStatus",
        ) => 2.0,
        _ => 20.0,
    }
}

impl<V: Venue> Venue for Metered<V> {
    async fn info(&self, body: Value) -> Result<Value, VenueError> {
        self.take(info_weight(&body)).await;
        self.inner.info(body).await
    }

    async fn exchange(&self, body: Value) -> Result<Value, VenueError> {
        let n = body["action"]["orders"]
            .as_array()
            .or_else(|| body["action"]["cancels"].as_array())
            .map_or(1, Vec::len);
        self.take(1.0 + (n / 40) as f64).await;
        self.inner.exchange(body).await
    }
}

/// **Write a status file whole**, under another name and moved into place,
/// so a reader sees the previous one or this one.
pub fn write_status<T: Serialize>(folder: &Path, name: &str, report: &T) -> std::io::Result<()> {
    let path = folder.join(name);
    let tmp = folder.join(format!(".{name}.tmp"));
    std::fs::write(&tmp, serde_json::to_vec_pretty(report)?)?;
    std::fs::rename(tmp, path)
}

/// galata-exec's status file for a venue: what the guard reads.
pub fn exec_status(venue: &str) -> String {
    format!("exec-{venue}.json")
}

/// The guard's status file for a venue.
pub fn guard_status(venue: &str) -> String {
    format!("exec-guard-{venue}.json")
}

/// The heartbeat in galata-exec's status file, where it can be read.
pub fn heartbeat(folder: &Path, venue: &str) -> Option<u64> {
    let bytes = std::fs::read(folder.join(exec_status(venue))).ok()?;
    serde_json::from_slice::<Value>(&bytes).ok()?["heartbeat_ms"].as_u64()
}

/// **Everything a start needs, read and checked**: the settings, the status
/// folder, the master's address, the fingerprint key and the ledger's
/// bindings. A refusal names the setting or the secret, never a value.
pub struct Started {
    /// `[exec.<venue>]`.
    pub exec: ExecVenue,
    /// The status folder.
    pub status: PathBuf,
    /// The master's alias.
    pub master: Account,
    /// The master's address.
    pub master_address: Address,
    /// The key the ledger fingerprints addresses under.
    pub fingerprint_key: FingerprintKey,
    /// The ledger's bindings of the venue.
    pub bindings: Bindings,
    /// The dexes the master's account is read on, besides the main one.
    pub dexes: Vec<String>,
}

impl Started {
    /// Read and check it all.
    pub fn read(
        config: &Config,
        venue: &str,
        secrets: &dyn SecretSource,
    ) -> Result<Started, String> {
        let exec = ExecVenue::from_config(config, venue).map_err(|e| e.to_string())?;
        // **Not before its module is built** (`add-derive-algo-execution`,
        // tasks 7.2 onward): its configuration is checked, and nothing of
        // Hyperliquid's is started for it.
        if venue == crate::config::DERIVE {
            return Err(format!(
                "galata-exec trades {venue} once its Derive module is built; its configuration \
                 is read and checked, and nothing is started"
            ));
        }
        let ledger = config
            .ledger
            .as_ref()
            .ok_or("[ledger] is not declared: galata-exec resolves through its bindings")?;
        let var = exec
            .master_address_var(config)
            .ok_or("the master has no address variable")?;
        let master_address = secrets
            .secret(&var)
            .ok()
            .and_then(|s| Address::parse(s.expose()))
            .ok_or_else(|| format!("{var} does not hold an address"))?;
        let fingerprint_key = secrets
            .secret(&ledger.fingerprint_key_var)
            .map(FingerprintKey::new)
            .map_err(|_| format!("{} is not set", ledger.fingerprint_key_var))?;
        let bindings = Bindings::read(&ledger.root, venue).map_err(|e| e.to_string())?;
        let dexes = ledger
            .account
            .get(&exec.master)
            .map(|a| a.dexes.iter().filter(|d| !d.is_empty()).cloned().collect())
            .unwrap_or_default();
        Ok(Started {
            master: Account::new(exec.master.clone()).map_err(|e| e.to_string())?,
            exec,
            status: config.paths.status.clone(),
            master_address,
            fingerprint_key,
            bindings,
            dexes,
        })
    }

    /// **Resolve the accounts and read the instruments**, on `venue`: every
    /// sub-account, an algo account or a shared one, by the ledger's binding
    /// of its alias; and the master, by its own address, only where the
    /// configuration declares it shared. A master that is not declared shared
    /// resolves to nothing, so nothing can be sent for it.
    pub async fn resolve<V: Venue>(&self, venue: &V) -> Result<(Resolved, Assets), String> {
        let subs: Vec<String> = self
            .exec
            .every_account()
            .into_iter()
            .filter(|alias| !self.exec.is_master(alias))
            .collect();
        let mut resolved = accounts::resolve(
            venue,
            &self.master,
            self.master_address,
            &self.fingerprint_key,
            &self.bindings,
            &subs,
        )
        .await
        .map_err(|e| e.to_string())?;
        if let Some(master) = self.shared_master() {
            resolved.0.insert(master.to_string(), self.master_address);
        }
        let assets = Assets::load(venue, &self.dexes).await?;
        Ok((resolved, assets))
    }

    /// The master's alias, where the configuration declares it shared: the
    /// one account signed for with no vault.
    pub fn shared_master(&self) -> Option<&str> {
        self.exec
            .shared
            .iter()
            .find(|alias| self.exec.is_master(alias))
            .map(String::as_str)
    }

    /// The shared accounts and their clients, as the configuration declares
    /// them: checked when it was read.
    pub fn shared(&self, venue: &str) -> galata_wire::shared::Shared {
        self.exec.shared(venue).unwrap_or_default()
    }
}

/// An API wallet key from the secret named `var`.
pub fn key(secrets: &dyn SecretSource, var: &str) -> Result<ApiKey, String> {
    secrets
        .secret(var)
        .ok()
        .and_then(|s| ApiKey::parse(s.expose()))
        .ok_or_else(|| format!("{var} does not hold an API wallet key"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standin::Standin;
    use serde_json::json;

    #[tokio::test]
    async fn a_request_waits_once_its_share_of_the_minute_is_spent() {
        let v = Metered::new(Standin::default(), 0.02);
        // 24 weight a minute: one heavy read fits, a second does not.
        v.info(json!({"type": "openOrders"})).await.unwrap();
        let second = tokio::time::timeout(
            Duration::from_millis(200),
            v.info(json!({"type": "openOrders"})),
        )
        .await;
        assert!(second.is_err(), "the second waits for the minute");
        // A light read still fits.
        tokio::time::timeout(
            Duration::from_millis(200),
            v.info(json!({"type": "orderStatus"})),
        )
        .await
        .expect("2 more weight fits")
        .unwrap();
    }

    const MASTER: &str = "0x1111111111111111111111111111111111111111";
    const SUB1: &str = "0x2222222222222222222222222222222222222222";
    const SUB2: &str = "0x3333333333333333333333333333333333333333";

    /// What `Started::read` gives for `[exec.hyperliquid]` holding `exec`,
    /// with the master's two sub-accounts bound by the ledger.
    fn started(exec: &str) -> Started {
        use galata_datawatch::config::Secret;
        use galata_datawatch::ledger::accounts::fingerprint;
        let exec: ExecVenue = toml::from_str(&format!(
            "network = \"mainnet\"\nmaster = \"acct\"\nagent_key_var = \"K\"\n\
             exec_share = 0.5\nguard_key_var = \"G\"\n{exec}"
        ))
        .unwrap();
        let key = FingerprintKey::new(Secret::new("test-fingerprint-key"));
        let master = Account::new("acct").unwrap();
        let bindings = Bindings::from_seen([(SUB1, 1), (SUB2, 2)].into_iter().map(
            |(address, ordinal)| galata_wire::AccountSeen {
                master: master.clone(),
                ordinal,
                fingerprint: fingerprint(&key, address),
                name: None,
            },
        ));
        Started {
            exec,
            status: PathBuf::from("unused"),
            master,
            master_address: Address::parse(MASTER).unwrap(),
            fingerprint_key: key,
            bindings,
            dexes: Vec::new(),
        }
    }

    fn venue() -> Standin {
        let v = Standin::default();
        v.with(|s| s.subs = vec![SUB1.into(), SUB2.into()]);
        v
    }

    #[tokio::test]
    async fn the_master_resolves_to_its_address_only_where_it_is_declared_shared() {
        // Algo accounts alone: the master resolves to nothing.
        let algo = started("accounts = [\"acct_s1\"]");
        let (resolved, _) = algo.resolve(&venue()).await.unwrap();
        assert_eq!(resolved.0.len(), 1);
        assert_eq!(resolved.0["acct_s1"], Address::parse(SUB1).unwrap());
        assert!(!resolved.0.contains_key("acct"));
        assert_eq!(algo.shared_master(), None);
        assert!(algo.shared("hyperliquid").accounts.is_empty());

        // The master declared shared beside it: its own address, by no
        // binding, and the sub-account's as before.
        let shared = started("accounts = [\"acct_s1\"]\nshared = [\"acct\"]");
        let (resolved, _) = shared.resolve(&venue()).await.unwrap();
        assert_eq!(resolved.0["acct"], Address::parse(MASTER).unwrap());
        assert_eq!(resolved.0["acct_s1"], Address::parse(SUB1).unwrap());
        assert_eq!(shared.shared_master(), Some("acct"));
        assert!(shared.shared("hyperliquid").is_shared("acct"));
        assert_eq!(
            format!("{resolved:?}"),
            r#"["acct", "acct_s1"]"#,
            "no address prints"
        );
    }

    #[tokio::test]
    async fn a_shared_sub_account_resolves_by_its_binding_and_the_master_does_not() {
        let s = started("accounts = [\"acct_s1\"]\nshared = [\"acct_s2\"]");
        let (resolved, _) = s.resolve(&venue()).await.unwrap();
        assert_eq!(resolved.0["acct_s2"], Address::parse(SUB2).unwrap());
        assert!(!resolved.0.contains_key("acct"));
        assert_eq!(
            s.shared_master(),
            None,
            "a shared sub-account names its vault"
        );
        // A shared sub-account the venue no longer lists refuses the start,
        // as an algo account's does.
        let gone = Standin::default();
        gone.with(|s| s.subs = vec![SUB1.into()]);
        assert!(s.resolve(&gone).await.is_err());
    }

    #[test]
    fn a_status_file_is_written_whole_and_its_heartbeat_read_back() {
        let dir = std::env::temp_dir().join(format!("exec-status-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        write_status(
            &dir,
            &exec_status("hyperliquid"),
            &json!({"heartbeat_ms": 42}),
        )
        .unwrap();
        assert_eq!(heartbeat(&dir, "hyperliquid"), Some(42));
        assert_eq!(heartbeat(&dir, "nowhere"), None);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
