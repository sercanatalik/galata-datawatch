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

    /// Resolve the accounts and read the instruments, on `venue`.
    pub async fn resolve<V: Venue>(&self, venue: &V) -> Result<(Resolved, Assets), String> {
        let resolved = accounts::resolve(
            venue,
            &self.master,
            self.master_address,
            &self.fingerprint_key,
            &self.bindings,
            &self.exec.accounts,
        )
        .await
        .map_err(|e| e.to_string())?;
        let assets = Assets::load(venue, &self.dexes).await?;
        Ok((resolved, assets))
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
