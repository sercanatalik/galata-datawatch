//! **The Derive guard** (`add-derive-algo-execution`, task 7.10, design D5;
//! `derive-execution`, "The guard cancels every order on Derive when
//! galata-exec stops").
//!
//! A process of its own, with a session key of its own, limited to the
//! declared subaccounts. It reads galata-exec's heartbeat from the status
//! folder, and while that is older than the declared seconds it sends the
//! venue's `cancel_all` for each declared subaccount, again at every check.
//!
//! ```text
//!   heartbeat fresh   nothing
//!   heartbeat stale   each subaccount: its open orders counted, then cancel_all
//!                     refused -> stated by alias, with the venue's reason
//!   every key_check   its own key checked as galata-exec's is
//! ```
//!
//! **It signs nothing**: `cancel_all` is an authenticated request, not a
//! signed action, and this module reaches no encoder (`check-encoder-reach.sh`
//! holds that). It cancels whatever rests on a declared subaccount: a Derive
//! subaccount galata-exec trades is an algo account, never shared.

use std::collections::BTreeMap;
use std::time::Duration;

use serde::Serialize;
use serde_json::json;

use crate::derive::{DeriveVenue, KeyRefusal, Subaccounts, check_key};

/// How often the guard reads the heartbeat.
pub const EVERY: Duration = Duration::from_secs(5);

/// **What the Derive guard states of itself**, beside galata-exec's report.
/// No id, address or key.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct DeriveGuardReport {
    /// The venue.
    pub venue: String,
    /// When it last checked.
    pub checked_ms: u64,
    /// galata-exec's heartbeat as it last read it.
    pub exec_heartbeat_ms: Option<u64>,
    /// Whether that heartbeat was stale.
    pub stale: bool,
    /// The reads of galata-exec's report that failed since the guard
    /// started; each left the heartbeat as last read.
    pub heartbeat_reads_failed: u64,
    /// When it last cancelled because galata-exec had stopped, and how many
    /// orders were open then.
    pub last_cancelled: Option<(u64, usize)>,
    /// Each subaccount whose last `cancel_all` the venue refused: when, and
    /// the venue's reason.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub refused: BTreeMap<String, (u64, String)>,
    /// Its key's expiry, ms.
    pub key_expiry_ms: Option<u64>,
    /// Whole days before it.
    pub key_days_left: Option<u64>,
    /// Whether fewer than the declared days remain.
    pub key_warn: bool,
    /// Why its key no longer passes its check.
    pub key_refused: Option<String>,
    /// Why its key could not be checked: the venue did not answer.
    pub key_unchecked: Option<String>,
    /// Its last failure, with its time.
    pub last_failure: Option<(u64, String)>,
    /// Why it refused to start, where it did.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start_refused: Option<String>,
}

/// **The guard of galata-exec's Derive subaccounts.**
pub struct DeriveGuard<V: DeriveVenue> {
    venue: V,
    subaccounts: Subaccounts,
    stale_ms: u64,
    /// What it reports.
    pub report: DeriveGuardReport,
}

impl<V: DeriveVenue> DeriveGuard<V> {
    /// A guard of `subaccounts`, cancelling once a heartbeat is `stale_secs`
    /// old.
    pub fn new(venue: V, subaccounts: Subaccounts, stale_secs: u64) -> DeriveGuard<V> {
        DeriveGuard {
            venue,
            subaccounts,
            stale_ms: stale_secs * 1000,
            report: DeriveGuardReport {
                venue: crate::config::DERIVE.into(),
                ..DeriveGuardReport::default()
            },
        }
    }

    /// **One check at `now_ms`** with galata-exec's heartbeat as read (`None`
    /// where its report could not be read): while stale, `cancel_all` for
    /// each subaccount. How many orders were open on those it cancelled.
    pub async fn check(&mut self, heartbeat_ms: Option<u64>, now_ms: u64) -> usize {
        self.report.checked_ms = now_ms;
        self.report.exec_heartbeat_ms = heartbeat_ms;
        let stale = heartbeat_ms.is_none_or(|h| now_ms.saturating_sub(h) > self.stale_ms);
        self.report.stale = stale;
        if !stale {
            return 0;
        }
        let mut cancelled = 0;
        for (alias, id) in self.subaccounts.0.clone() {
            // Counted for the report; a read that fails cancels all the same.
            let open = self
                .venue
                .private("private/get_open_orders", json!({ "subaccount_id": id }))
                .await
                .ok()
                .and_then(|a| a["orders"].as_array().map(Vec::len))
                .unwrap_or(0);
            match self
                .venue
                .private("private/cancel_all", json!({ "subaccount_id": id }))
                .await
            {
                Ok(_) => {
                    cancelled += open;
                    self.report.refused.remove(&alias);
                }
                Err(e) => {
                    let why = e.to_string();
                    self.report.last_failure = Some((now_ms, format!("{alias}: {why}")));
                    self.report.refused.insert(alias, (now_ms, why));
                }
            }
        }
        if cancelled > 0 {
            self.report.last_cancelled = Some((now_ms, cancelled));
        }
        cancelled
    }

    /// **Check its own key** at `now_ms`, as galata-exec checks its key.
    pub async fn check_key(&mut self, now_ms: u64, warn_days: u32) {
        match check_key(&self.venue, &self.subaccounts, now_ms, warn_days).await {
            Ok(standing) => {
                self.report.key_expiry_ms = standing.expiry_ms;
                self.report.key_days_left = standing.days_left;
                self.report.key_warn = standing.warn;
                self.report.key_refused = None;
                self.report.key_unchecked = None;
            }
            Err(KeyRefusal::Unasked(e)) => self.report.key_unchecked = Some(e.to_string()),
            Err(refusal) => {
                self.report.key_refused = Some(refusal.to_string());
                self.report.key_unchecked = None;
            }
        }
    }
}

/// **Start the Derive guard**: its key resolved and checked, then a check
/// every [`EVERY`] until `stop`. A refusal at start is written where health
/// reads it before the guard stops.
pub async fn start(
    config: &galata_datawatch::config::Config,
    secrets: &dyn galata_datawatch::config::SecretSource,
    stop: impl std::future::Future<Output = ()>,
) -> Result<(), String> {
    use crate::run::{HeartbeatReader, guard_status, write_status};
    const VENUE: &str = crate::config::DERIVE;
    let folder = config.paths.status.clone();
    let write = |report: &DeriveGuardReport| {
        if let Err(e) = write_status(&folder, &guard_status(VENUE), report) {
            tracing::warn!(error = %e, "the guard's status could not be written");
        }
    };
    let (mut guard, warn_days, every_key) = match checked(config, secrets).await {
        Ok(started) => started,
        Err(why) => {
            write(&DeriveGuardReport {
                venue: VENUE.into(),
                checked_ms: crate::venue::now_ms(),
                start_refused: Some(why.clone()),
                ..DeriveGuardReport::default()
            });
            return Err(why);
        }
    };
    tracing::info!("guarding");
    let mut tick = tokio::time::interval(EVERY);
    let mut beats = HeartbeatReader::default();
    let mut keys = tokio::time::interval(every_key);
    keys.tick().await;
    tokio::pin!(stop);
    loop {
        tokio::select! {
            () = &mut stop => return Ok(()),
            _ = keys.tick() => {
                guard.check_key(crate::venue::now_ms(), warn_days).await;
                write(&guard.report);
            }
            _ = tick.tick() => {
                let beat = beats.read(&folder, VENUE);
                let n = guard.check(beat, crate::venue::now_ms()).await;
                guard.report.heartbeat_reads_failed = beats.failed();
                if guard.report.stale {
                    tracing::warn!(open = n, "galata-exec's heartbeat is stale: cancel_all sent");
                }
                write(&guard.report);
            }
        }
    }
}

/// The guard's start checks: its key, by the ledger's bindings, limited to
/// the declared subaccounts.
async fn checked(
    config: &galata_datawatch::config::Config,
    secrets: &dyn galata_datawatch::config::SecretSource,
) -> Result<(DeriveGuard<crate::derive::Http>, u32, Duration), String> {
    use crate::config::{ExecVenue, Network};
    use crate::derive::{Http, resolve, rest_root};
    use galata_datawatch::adapters::derive_xyz::sign::SessionKey;
    use galata_datawatch::ledger::accounts::{Bindings, FingerprintKey};

    const VENUE: &str = crate::config::DERIVE;
    let exec = ExecVenue::from_config(config, VENUE).map_err(|e| e.to_string())?;
    let ledger = config
        .ledger
        .as_ref()
        .ok_or("[ledger] is not declared: the guard resolves through its bindings")?;
    let wallet_var = exec
        .master_address_var(config)
        .ok_or("the master has no wallet variable in [ledger.account]")?;
    let wallet = secrets
        .secret(&wallet_var)
        .map_err(|_| format!("{wallet_var} is not set"))?;
    let fingerprint_key = secrets
        .secret(&ledger.fingerprint_key_var)
        .map(FingerprintKey::new)
        .map_err(|_| format!("{} is not set", ledger.fingerprint_key_var))?;
    let bindings = Bindings::read(&ledger.root, VENUE).map_err(|e| e.to_string())?;
    let master = galata_wire::Account::new(exec.master.clone()).map_err(|e| e.to_string())?;
    let key = secrets
        .secret(&exec.guard_key_var)
        .map_err(|_| format!("{} is not set", exec.guard_key_var))?;
    let session =
        SessionKey::from_secret(&key).map_err(|e| format!("{}: {e}", exec.guard_key_var))?;
    let root = match exec.network {
        Network::Mainnet => rest_root(Network::Mainnet),
        Network::Testnet => rest_root(Network::Testnet),
    };
    let venue = Http::new(root, wallet, session);
    let subaccounts = resolve(&venue, &master, &fingerprint_key, &bindings, &exec.accounts)
        .await
        .map_err(|e| e.to_string())?;
    let mut guard = DeriveGuard::new(venue, subaccounts, exec.heartbeat_stale_secs);
    guard
        .check_key(crate::venue::now_ms(), exec.agent_key_warn_days)
        .await;
    if let Some(why) = guard
        .report
        .key_refused
        .clone()
        .or(guard.report.key_unchecked.clone())
    {
        return Err(format!("the guard's key: {why}"));
    }
    Ok((
        guard,
        exec.agent_key_warn_days,
        Duration::from_secs(exec.key_check_secs()),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_standin::DeriveStandin;

    const S4: u64 = 125_903;
    const S5: u64 = 125_904;
    const T0: u64 = 1_796_000_000_000;

    fn guard(v: &DeriveStandin) -> DeriveGuard<DeriveStandin> {
        v.with(|s| {
            s.now_s = T0 / 1000;
            s.subaccounts = vec![S4, S5];
            s.set_key(
                &["trade:orderbook:all"],
                &[],
                Some(&[S4, S5]),
                (T0 + 90 * 86_400_000) / 1000,
            );
        });
        let subs = Subaccounts(BTreeMap::from([
            ("purse_s4".to_string(), S4),
            ("purse_s5".to_string(), S5),
        ]));
        DeriveGuard::new(v.clone(), subs, 20)
    }

    /// derive-execution, "galata-exec hung with its connection open": three
    /// orders rest, the heartbeat stops, and the guard cancels all three
    /// within the declared seconds plus one check, then again while stale.
    #[tokio::test]
    async fn a_stale_heartbeat_cancels_every_order_on_each_subaccount_and_again() {
        let v = DeriveStandin::default();
        let mut g = guard(&v);
        v.with(|s| {
            for label in ["a", "b", "c"] {
                s.rest(S4, "ETH-PERP", label);
            }
        });
        let beat = T0;
        assert_eq!(g.check(Some(beat), T0 + 20_000).await, 0, "not yet stale");
        assert_eq!(v.with(|s| s.open_on(S4).len()), 3);
        assert!(!g.report.stale);

        let at = T0 + 20_000 + EVERY.as_millis() as u64;
        assert_eq!(g.check(Some(beat), at).await, 3);
        assert!(v.with(|s| s.open_on(S4).is_empty()));
        assert_eq!(g.report.last_cancelled, Some((at, 3)));
        // Still stale: sent again, for each subaccount.
        g.check(Some(beat), at + 5_000).await;
        let sent = v.with(|s| {
            s.asked
                .iter()
                .filter(|m| **m == "private/cancel_all")
                .count()
        });
        assert_eq!(sent, 4);
        // No report from galata-exec at all is stale too.
        g.check(None, at + 10_000).await;
        assert!(g.report.stale);
        // It never signed: no order or replacement was sent.
        assert_eq!(v.with(|s| s.signed()), 0);
    }

    /// derive-execution, "A refused cancel-all".
    #[tokio::test]
    async fn a_refused_cancel_all_is_stated_by_alias_with_the_venues_reason() {
        let v = DeriveStandin::default();
        let mut g = guard(&v);
        v.with(|s| {
            s.refuse_cancel_all
                .insert(S5, "code 14014: Rate limit exceeded".into())
        });
        g.check(None, T0).await;
        let (_, why) = &g.report.refused["purse_s5"];
        assert!(why.contains("14014"), "{why}");
        assert!(!g.report.refused.contains_key("purse_s4"));
        let text = serde_json::to_value(&g.report).unwrap().to_string();
        assert!(!text.contains(&S5.to_string()), "{text}");
        // Accepted again: no longer stated.
        v.with(|s| s.refuse_cancel_all.clear());
        g.check(None, T0 + 5_000).await;
        assert!(g.report.refused.is_empty());
    }

    /// The guard's key no longer covers a subaccount: the venue refuses that
    /// subaccount's cancel-all (14020, measured), the guard states it by
    /// alias, and the other subaccount's orders are still cancelled.
    #[tokio::test]
    async fn a_subaccount_outside_the_guards_key_is_refused_and_the_rest_cancelled() {
        let v = DeriveStandin::default();
        let mut g = guard(&v);
        v.with(|s| {
            s.rest(S4, "ETH-PERP", "s1-a");
            s.rest(S5, "ETH-PERP", "s1-b");
            s.set_key(
                &["trade:orderbook:all"],
                &[],
                Some(&[S4]),
                (T0 + 90 * 86_400_000) / 1000,
            );
        });
        g.check(None, T0).await;
        let (_, why) = &g.report.refused["purse_s5"];
        assert!(why.contains("14020"), "{why}");
        assert!(!g.report.refused.contains_key("purse_s4"));
        assert!(v.with(|s| s.open_on(S4)).is_empty());
        assert_eq!(v.with(|s| s.open_on(S5)).len(), 1);
    }

    #[tokio::test]
    async fn its_key_is_checked_as_galata_execs_is() {
        let v = DeriveStandin::default();
        let mut g = guard(&v);
        g.check_key(T0, 14).await;
        assert_eq!(
            (g.report.key_days_left, g.report.key_refused.clone()),
            (Some(90), None)
        );
        v.with(|s| {
            s.set_key(
                &["trade:all", "withdraw"],
                &[],
                Some(&[S4, S5]),
                T0 / 1000 + 86_400,
            )
        });
        g.check_key(T0, 14).await;
        assert!(
            g.report
                .key_refused
                .as_deref()
                .is_some_and(|w| w.contains("`withdraw`"))
        );
        v.with(|s| s.unanswered = true);
        g.check_key(T0, 14).await;
        assert!(g.report.key_unchecked.is_some());
    }
}
