//! **The guard** (`execution-gateway`, "A guard cancels the account's orders
//! when galata-exec stops"; task 6.6b).
//!
//! A process of its own, with an API wallet of its own, so its nonces never
//! meet galata-exec's. It reads galata-exec's heartbeat from the status
//! folder, and while that is older than the declared seconds it cancels every
//! open order on each account galata-exec trades. It can sign nothing else:
//! [`Canceller`] builds cancels alone.

use serde::Serialize;
use serde_json::Value;

use crate::accounts::Resolved;
use crate::exec::Assets;
use crate::sign::{Action, CancelOne};
use crate::venue::{Signer, Venue};

/// **A signer that can only cancel**: the guard's.
pub struct Canceller(Signer);

impl Canceller {
    /// Cancel with `signer`'s wallet.
    pub fn new(signer: Signer) -> Canceller {
        Canceller(signer)
    }

    /// The request cancelling `cancels` on the sub-account `vault`.
    pub fn cancels(&self, cancels: Vec<CancelOne>, vault: crate::sign::Address) -> Value {
        self.0.request(&Action::Cancel { cancels }, vault)
    }
}

/// What the guard states of itself, beside galata-exec's report.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct GuardReport {
    /// The venue.
    pub venue: String,
    /// When it last checked.
    pub checked_ms: u64,
    /// galata-exec's heartbeat as it last read it.
    pub exec_heartbeat_ms: Option<u64>,
    /// Whether that heartbeat was stale.
    pub stale: bool,
    /// When it last cancelled because galata-exec had stopped, and how many.
    pub last_cancelled: Option<(u64, usize)>,
    /// Its last failure, with its time.
    pub last_failure: Option<(u64, String)>,
}

/// **The guard of one venue's accounts.**
pub struct Guard<V: Venue> {
    venue: V,
    canceller: Canceller,
    accounts: Resolved,
    assets: Assets,
    stale_ms: u64,
    /// What it reports.
    pub report: GuardReport,
}

impl<V: Venue> Guard<V> {
    /// A guard of `accounts`, cancelling once a heartbeat is `stale_secs` old.
    pub fn new(
        venue_name: &str,
        venue: V,
        canceller: Canceller,
        accounts: Resolved,
        assets: Assets,
        stale_secs: u64,
    ) -> Guard<V> {
        Guard {
            venue,
            canceller,
            accounts,
            assets,
            stale_ms: stale_secs * 1_000,
            report: GuardReport {
                venue: venue_name.into(),
                ..GuardReport::default()
            },
        }
    }

    /// **One check at `now_ms`** with galata-exec's heartbeat as read (`None`
    /// where its report could not be read): while stale, every open order on
    /// every account is cancelled. How many were.
    pub async fn check(&mut self, heartbeat_ms: Option<u64>, now_ms: u64) -> usize {
        self.report.checked_ms = now_ms;
        self.report.exec_heartbeat_ms = heartbeat_ms;
        let stale = heartbeat_ms.is_none_or(|h| now_ms.saturating_sub(h) > self.stale_ms);
        self.report.stale = stale;
        if !stale {
            return 0;
        }
        let mut cancelled = 0;
        for (alias, sub) in self.accounts.0.clone() {
            // On every dex the account trades, not the main one alone.
            let open = match crate::exec::open_orders(&self.venue, sub, &self.assets).await {
                Ok(open) => open,
                Err(e) => {
                    self.report.last_failure = Some((now_ms, e));
                    continue;
                }
            };
            let cancels: Vec<CancelOne> = open
                .iter()
                .filter_map(|o| {
                    let (a, _) = self.assets.of(o["coin"].as_str()?)?;
                    Some(CancelOne {
                        a,
                        o: o["oid"].as_u64()?,
                    })
                })
                .collect();
            if cancels.is_empty() {
                continue;
            }
            let n = cancels.len();
            match self
                .venue
                .exchange(self.canceller.cancels(cancels, sub))
                .await
            {
                Ok(answer) if answer["status"] == "ok" => cancelled += n,
                Ok(answer) => {
                    self.report.last_failure =
                        Some((now_ms, format!("{alias}: {}", answer["response"])));
                }
                Err(e) => self.report.last_failure = Some((now_ms, e.to_string())),
            }
        }
        if cancelled > 0 {
            self.report.last_cancelled = Some((now_ms, cancelled));
        }
        cancelled
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sign::{Address, ApiKey, Network};
    use crate::standin::Standin;
    use std::collections::BTreeMap;

    const SUB: &str = "0x2222222222222222222222222222222222222222";

    async fn guard(v: &Standin) -> Guard<Standin> {
        let accounts = Resolved(BTreeMap::from([(
            "main_s1".to_string(),
            Address::parse(SUB).unwrap(),
        )]));
        let assets = Assets::load(v, &[]).await.unwrap();
        let signer = Signer::new(ApiKey::parse(&"cd".repeat(32)).unwrap(), Network::Mainnet);
        Guard::new(
            "hyperliquid",
            v.clone(),
            Canceller::new(signer),
            accounts,
            assets,
            20,
        )
    }

    #[tokio::test]
    async fn a_live_heartbeat_leaves_orders_and_a_stale_one_cancels_them_all() {
        let v = Standin::default();
        v.rest(SUB, Some("0x67610007000000010000000000000001"));
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        assert_eq!(g.check(Some(100_000), 110_000).await, 0, "ten seconds old");
        assert_eq!(v.open_on(SUB).len(), 2);
        assert_eq!(
            g.check(Some(100_000), 121_000).await,
            2,
            "twenty-one seconds old"
        );
        assert!(v.open_on(SUB).is_empty());
        assert_eq!(g.report.last_cancelled, Some((121_000, 2)));
        let sent = v.with(|s| s.sent.clone());
        assert!(sent.iter().all(|b| b["action"]["type"] == "cancel"));
        assert!(sent.iter().all(|b| b["vaultAddress"] == SUB));
    }

    #[tokio::test]
    async fn a_stale_heartbeat_cancels_the_xyz_dexs_orders_too() {
        let v = Standin::default();
        v.rest(SUB, None);
        v.rest_xyz(SUB, None);
        let accounts = Resolved(BTreeMap::from([(
            "main_s1".to_string(),
            Address::parse(SUB).unwrap(),
        )]));
        let assets = Assets::load(&v, &["xyz".to_string()]).await.unwrap();
        let signer = Signer::new(ApiKey::parse(&"cd".repeat(32)).unwrap(), Network::Mainnet);
        let mut g = Guard::new(
            "hyperliquid",
            v.clone(),
            Canceller::new(signer),
            accounts,
            assets,
            20,
        );
        assert_eq!(g.check(None, 1).await, 2, "both dexes");
        assert!(v.open_on(SUB).is_empty());
    }

    #[tokio::test]
    async fn no_report_at_all_is_stale() {
        let v = Standin::default();
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        assert_eq!(g.check(None, 1).await, 1);
    }
}
