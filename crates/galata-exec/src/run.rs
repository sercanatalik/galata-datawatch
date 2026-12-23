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

/// How long a request made from a serving loop waits for the budget before
/// it fails. The loop writes the heartbeat every 5 s and the guard calls it
/// stale at 20 s: a turn may not be held near either.
pub const LOOP_WAIT: Duration = Duration::from_secs(2);

/// The part of the share every request may use. The rest is kept for the
/// requests that remove risk ([`Class::Protective`]).
pub const ROUTINE_PART: f64 = 0.7;

/// What the budget refuses a request with.
pub const BUDGET_SPENT: &str = "the venue budget is spent";

/// Whether a request removes risk.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Class {
    /// A cancel, the cancel deadline, or the read of open orders a cancel
    /// of everything needs: it may use the whole share.
    Protective,
    /// Every other request, a placement included: [`ROUTINE_PART`] of it.
    Routine,
}

/// An info request's class: the listing of open orders is what a cancel-all,
/// a halt and the guard read before they cancel.
pub fn info_class(body: &Value) -> Class {
    match body["type"].as_str() {
        Some("openOrders" | "frontendOpenOrders") => Class::Protective,
        _ => Class::Routine,
    }
}

/// An exchange request's class, by its action: one that only cancels.
pub fn exchange_class(body: &Value) -> Class {
    match body["action"]["type"].as_str() {
        Some("cancel" | "cancelByCloid" | "scheduleCancel") => Class::Protective,
        _ => Class::Routine,
    }
}

#[derive(Debug)]
struct Budget {
    allowance: f64,
    spent: Mutex<Vec<(Instant, f64)>>,
    serving: std::sync::atomic::AtomicBool,
    refused: std::sync::atomic::AtomicU64,
}

/// **A venue metered to a share of its budget** (`execution-gateway`,
/// "Its share of the venue budget is declared"): each request waits until its
/// weight fits in the rolling minute. Once its caller serves a loop
/// ([`Venue::serving`]) it waits [`LOOP_WAIT`] at most and then fails, and a
/// request that is not protective fits within [`ROUTINE_PART`] of the share:
/// until 2026-12-12 a request waited up to a minute inside galata-exec's
/// loop, with no heartbeat written and no halt heard meanwhile.
///
/// A clone meters against the same budget. Until then galata-exec built two,
/// one for its loop and one for its commands, each with the whole share.
#[derive(Debug, Clone)]
pub struct Metered<V> {
    inner: V,
    budget: std::sync::Arc<Budget>,
}

impl<V: Venue> Metered<V> {
    /// `inner`, held to `share` of the budget.
    pub fn new(inner: V, share: f64) -> Metered<V> {
        Metered {
            inner,
            budget: std::sync::Arc::new(Budget {
                allowance: WEIGHT_PER_MINUTE * share,
                spent: Mutex::new(Vec::new()),
                serving: std::sync::atomic::AtomicBool::new(false),
                refused: std::sync::atomic::AtomicU64::new(0),
            }),
        }
    }

    async fn take(&self, weight: f64, class: Class, what: &Value) -> Result<(), VenueError> {
        use std::sync::atomic::Ordering;
        let began = Instant::now();
        loop {
            let serving = self.budget.serving.load(Ordering::Relaxed);
            let limit = if serving && class == Class::Routine {
                self.budget.allowance * ROUTINE_PART
            } else {
                self.budget.allowance
            };
            let wait = {
                let mut spent = self.budget.spent.lock().unwrap_or_else(|p| p.into_inner());
                let now = Instant::now();
                spent.retain(|(at, _)| now.duration_since(*at) < Duration::from_secs(60));
                let used: f64 = spent.iter().map(|(_, w)| w).sum();
                if used + weight <= limit || spent.is_empty() {
                    spent.push((now, weight));
                    None
                } else {
                    Some(Duration::from_secs(60) - now.duration_since(spent[0].0))
                }
            };
            match wait {
                None => return Ok(()),
                Some(d) if serving && began.elapsed() + d > LOOP_WAIT => {
                    self.budget.refused.fetch_add(1, Ordering::Relaxed);
                    let kind = what["type"]
                        .as_str()
                        .or_else(|| what["action"]["type"].as_str());
                    return Err(VenueError {
                        what: kind.unwrap_or("a request").to_string(),
                        why: BUDGET_SPENT.into(),
                    });
                }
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
        self.take(info_weight(&body), info_class(&body), &body)
            .await?;
        self.inner.info(body).await
    }

    async fn exchange(&self, body: Value) -> Result<Value, VenueError> {
        let n = body["action"]["orders"]
            .as_array()
            .or_else(|| body["action"]["cancels"].as_array())
            .map_or(1, Vec::len);
        self.take(1.0 + (n / 40) as f64, exchange_class(&body), &body)
            .await?;
        self.inner.exchange(body).await
    }

    fn serving(&self) {
        self.budget
            .serving
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    fn budget_refused(&self) -> u64 {
        self.budget
            .refused
            .load(std::sync::atomic::Ordering::Relaxed)
    }
}

/// **The guard's share of the venue budget**: one read of the open orders on
/// every declared dex of every account it guards, half as much again, each
/// minute, and never less than the 0.02 it had. It asks the venue only while
/// galata-exec's heartbeat is stale; until 2026-12-12 a fixed 0.02 bought
/// one read a minute, so two accounts on two dexes took three minutes to
/// look over once.
pub fn guard_share(accounts: usize, dexes: usize) -> f64 {
    let sweep = (accounts * dexes) as f64 * 20.0;
    (sweep * 1.5 / WEIGHT_PER_MINUTE).max(0.02)
}

/// **The dexes galata-exec last reported open orders on**, by account: what
/// the guard reads first when the heartbeat goes stale. Empty where the
/// report cannot be read or names none.
pub fn open_dexes(folder: &Path, venue: &str) -> std::collections::BTreeMap<String, Vec<String>> {
    let Some(report) = std::fs::read(folder.join(exec_status(venue)))
        .ok()
        .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
    else {
        return Default::default();
    };
    report["accounts"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(alias, account)| {
            let dexes = account["open_dexes"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|d| d.as_str().map(str::to_string))
                .collect();
            (alias.clone(), dexes)
        })
        .collect()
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

/// **galata-exec's heartbeat as a guard last read it** (`execution-gateway`,
/// "A guard cancels the account's orders when galata-exec stops").
///
/// galata-exec replaces its report by a rename every 5 s, and read from
/// another container the name is missing for about 200 ms at each
/// replacement. Until 2026-12-17 the guard took such a read for a stale
/// heartbeat and cancelled every order at once. A failed read now leaves the
/// last heartbeat as it was: it is a time, so it still goes stale by itself
/// exactly when galata-exec's own last write does. No window is kept, since a
/// window could only call it stale earlier than the declared limit.
///
/// ```text
///   read ok, not older --> that heartbeat, and it is kept
///   read ok, older ------> the kept one (a newer one always wins)
///   read fails ----------> the kept one, one failed read counted
///   never read ----------> nothing: stale, as before
/// ```
#[derive(Debug, Default, Clone)]
pub struct HeartbeatReader {
    last: Option<u64>,
    failed: u64,
}

impl HeartbeatReader {
    /// The heartbeat to judge now: as read, or as last read.
    pub fn read(&mut self, folder: &Path, venue: &str) -> Option<u64> {
        match heartbeat(folder, venue) {
            Some(beat) => {
                if self.last.is_none_or(|last| beat >= last) {
                    self.last = Some(beat);
                }
            }
            None => self.failed += 1,
        }
        self.last
    }

    /// The reads that failed since the guard started.
    pub fn failed(&self) -> u64 {
        self.failed
    }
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
        // Derive has its own start (`crate::derive_serve::start`): nothing of
        // Hyperliquid's is started for it.
        if venue == crate::config::DERIVE {
            return Err(format!(
                "{venue} is started by its own module, not Hyperliquid's: its configuration is \
                 read and checked, and nothing of Hyperliquid's is started"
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

    const OPEN_ORDERS_READ: &str = crate::exec::OPEN_ORDERS;

    // --- In a serving loop a request does not wait long, and cancels are
    //     the last to be refused (`bound-exec-venue-waits`).

    fn order() -> Value {
        json!({"action": {"type": "order", "orders": [{}]}})
    }

    fn cancel() -> Value {
        json!({"action": {"type": "cancelByCloid", "cancels": [{}]}})
    }

    #[tokio::test]
    async fn a_serving_loops_request_fails_at_once_where_it_would_wait_long() {
        // 60 weight a minute: three heavy reads.
        let v = Metered::new(Standin::default(), 0.05);
        v.serving();
        for _ in 0..2 {
            v.info(json!({"type": "userFillsByTime"})).await.unwrap();
        }
        let began = Instant::now();
        let third = v.info(json!({"type": "userFillsByTime"})).await;
        assert!(
            began.elapsed() < Duration::from_millis(500),
            "it does not wait"
        );
        let refused = third.expect_err("past the routine part");
        assert_eq!(refused.why, BUDGET_SPENT);
        assert_eq!(refused.what, "userFillsByTime");
        assert_eq!(v.budget_refused(), 1);
    }

    #[tokio::test]
    async fn the_part_kept_for_cancels_is_there_when_routine_requests_have_spent_theirs() {
        // 60 a minute: 42 for routine requests, 18 kept.
        let v = Metered::new(Standin::default(), 0.05);
        v.serving();
        for _ in 0..2 {
            v.info(json!({"type": "userFillsByTime"})).await.unwrap();
        }
        assert!(v.exchange(order()).await.is_ok(), "41 of 42");
        assert!(v.exchange(order()).await.is_ok(), "42 of 42");
        let placement = v
            .exchange(order())
            .await
            .expect_err("a placement is routine");
        assert_eq!(placement.why, BUDGET_SPENT);
        assert_eq!(placement.what, "order");
        for _ in 0..18 {
            v.exchange(cancel())
                .await
                .expect("a cancel uses the kept part");
        }
        assert!(
            v.exchange(cancel()).await.is_err(),
            "and no more than the share"
        );
    }

    #[tokio::test]
    async fn the_read_a_cancel_all_needs_uses_the_kept_part() {
        // 100 a minute: 70 routine, 30 kept.
        let v = Metered::new(Standin::default(), 100.0 / WEIGHT_PER_MINUTE);
        v.serving();
        for _ in 0..3 {
            v.info(json!({"type": "userFillsByTime"})).await.unwrap();
        }
        assert!(v.info(json!({"type": "userFillsByTime"})).await.is_err());
        v.info(json!({"type": OPEN_ORDERS_READ}))
            .await
            .expect("80 of 100");
    }

    #[tokio::test]
    async fn before_it_serves_a_request_waits_as_ever_and_a_clone_shares_the_budget() {
        let v = Metered::new(Standin::default(), 0.02);
        let other = v.clone();
        v.info(json!({"type": "userFillsByTime"})).await.unwrap();
        let second = tokio::time::timeout(
            Duration::from_millis(200),
            other.info(json!({"type": "userFillsByTime"})),
        )
        .await;
        assert!(second.is_err(), "the clone waits on what the first spent");
        assert_eq!(v.budget_refused(), 0);
        other.serving();
        assert!(
            v.info(json!({"type": "userFillsByTime"})).await.is_err(),
            "and serves with it"
        );
        assert_eq!(other.budget_refused(), 1);
    }

    #[test]
    fn the_guards_share_buys_a_look_over_every_account_and_dex() {
        assert_eq!(guard_share(1, 1), 0.025);
        // Two accounts on two dexes: 80 a sweep, 120 a minute.
        assert_eq!(guard_share(2, 2), 0.1);
        assert_eq!(guard_share(0, 1), 0.02, "never less than it had");
    }

    #[test]
    fn the_dexes_with_orders_are_read_from_the_report() {
        let folder = tempfile::tempdir().unwrap();
        assert!(open_dexes(folder.path(), "hyperliquid").is_empty());
        let report = json!({"heartbeat_ms": 1, "accounts": {
            "acct_s1": {"open_dexes": ["xyz"]},
            "acct": {},
        }});
        write_status(folder.path(), &exec_status("hyperliquid"), &report).unwrap();
        let read = open_dexes(folder.path(), "hyperliquid");
        assert_eq!(read["acct_s1"], vec!["xyz".to_string()]);
        assert!(read["acct"].is_empty());
    }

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

    fn reader_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!("exec-beat-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn beat(dir: &Path, ms: u64) {
        write_status(
            dir,
            &exec_status("hyperliquid"),
            &json!({"heartbeat_ms": ms}),
        )
        .unwrap();
    }

    #[test]
    fn a_reader_returns_the_heartbeat_it_reads() {
        let dir = reader_dir("fresh");
        beat(&dir, 1_000);
        let mut r = HeartbeatReader::default();
        assert_eq!(r.read(&dir, "hyperliquid"), Some(1_000));
        assert_eq!(r.failed(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_missing_report_keeps_the_last_heartbeat_and_counts_one() {
        let dir = reader_dir("missing");
        beat(&dir, 1_000);
        let mut r = HeartbeatReader::default();
        r.read(&dir, "hyperliquid");
        // As a reader in another container sees it mid-replacement.
        std::fs::remove_file(dir.join(exec_status("hyperliquid"))).unwrap();
        assert_eq!(r.read(&dir, "hyperliquid"), Some(1_000));
        assert_eq!(r.failed(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_reader_that_never_read_returns_nothing() {
        let dir = reader_dir("never");
        let mut r = HeartbeatReader::default();
        assert_eq!(r.read(&dir, "hyperliquid"), None);
        assert_eq!(r.failed(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_report_that_is_not_json_keeps_the_last_heartbeat() {
        let dir = reader_dir("torn");
        beat(&dir, 1_000);
        let mut r = HeartbeatReader::default();
        r.read(&dir, "hyperliquid");
        std::fs::write(dir.join(exec_status("hyperliquid")), b"{\"heartbeat_").unwrap();
        assert_eq!(r.read(&dir, "hyperliquid"), Some(1_000));
        assert_eq!(r.failed(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_newer_heartbeat_replaces_the_kept_one_and_an_older_does_not() {
        let dir = reader_dir("newer");
        beat(&dir, 1_000);
        let mut r = HeartbeatReader::default();
        r.read(&dir, "hyperliquid");
        beat(&dir, 6_000);
        assert_eq!(r.read(&dir, "hyperliquid"), Some(6_000));
        beat(&dir, 2_000);
        assert_eq!(r.read(&dir, "hyperliquid"), Some(6_000));
        assert_eq!(r.failed(), 0);
        std::fs::remove_dir_all(dir).unwrap();
    }
}

/// Keep the returned handle alive until all signing work has stopped.
/// The file must remain in place so every process locks the same inode.
pub fn executor_lock(folder: &Path, venue: &str) -> Result<std::fs::File, String> {
    let venue = galata_wire::Venue::new(venue).map_err(|_| "invalid executor venue")?;
    std::fs::create_dir_all(folder).map_err(|e| e.to_string())?;
    let file = std::fs::File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(folder.join(format!(".exec-{venue}.lock")))
        .map_err(|e| e.to_string())?;
    file.try_lock()
        .map_err(|e| format!("cannot exclusively lock the local {venue} executor: {e}"))?;
    Ok(file)
}

#[test]
fn local_executor_exclusion_lasts_until_close() {
    let dir = tempfile::tempdir().unwrap();
    let lock = executor_lock(dir.path(), "hyperliquid").unwrap();
    assert!(executor_lock(dir.path(), "hyperliquid").is_err());
    assert!(executor_lock(dir.path(), "derive-xyz").is_ok());
    drop(lock);
    assert!(executor_lock(dir.path(), "hyperliquid").is_ok());
}
