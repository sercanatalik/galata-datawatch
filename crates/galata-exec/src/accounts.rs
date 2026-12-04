//! **Which sub-accounts galata-exec trades, and with which wallet**
//! (`execution-gateway`, tasks 6.2 and 6.3).
//!
//! ```text
//!   subAccounts(master) --fingerprint each--> the ledger's bindings --> alias -> address
//!   extraAgents(master) --> is galata-exec's API wallet approved, and until when
//! ```
//!
//! A sub-account is never configured by address: its address is asked of the
//! venue and matched to the alias the ledger bound its fingerprint to. No
//! refusal here names an address.

use std::collections::BTreeMap;

use galata_datawatch::ledger::accounts::{Bindings, FingerprintKey, fingerprint};
use galata_wire::Account;
use serde_json::json;

use crate::sign::Address;
use crate::venue::{Venue, VenueError};

/// Why galata-exec does not start.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum StartRefusal {
    /// The venue did not answer a question galata-exec must ask first.
    #[error("{0}; galata-exec does not trade what it could not check")]
    Unasked(VenueError),
    /// An alias the ledger has not bound.
    #[error(
        "`{0}` is not bound yet: the ledger has not discovered it under its master. Start \
         galata-exec once the ledger names it"
    )]
    Unbound(String),
    /// An alias bound once and no longer listed by the venue under its master.
    #[error("`{0}` is no longer one of its master's sub-accounts, as the venue lists them")]
    NotASub(String),
    /// The API wallet is not the master's.
    #[error("galata-exec's API wallet is not approved by the master")]
    NotApproved,
    /// The API wallet has expired.
    #[error("galata-exec's API wallet expired at {0}")]
    Expired(String),
}

/// The addresses of the aliases galata-exec trades.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Resolved(pub BTreeMap<String, Address>);

/// Never printed with its addresses.
impl std::fmt::Debug for Resolved {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.0.keys()).finish()
    }
}

/// **Resolve each alias** to the address of the sub-account the ledger bound
/// it to under `master`.
pub async fn resolve<V: Venue>(
    venue: &V,
    master: &Account,
    master_address: Address,
    key: &FingerprintKey,
    bindings: &Bindings,
    aliases: &[String],
) -> Result<Resolved, StartRefusal> {
    let listed = venue
        .info(json!({"type": "subAccounts", "user": master_address.text()}))
        .await
        .map_err(StartRefusal::Unasked)?;
    let mut by_alias = BTreeMap::new();
    for sub in listed.as_array().into_iter().flatten() {
        let Some(address) = sub["subAccountUser"].as_str().and_then(Address::parse) else {
            continue;
        };
        if let Some(alias) = bindings.alias_of(master, &fingerprint(key, &address.text())) {
            by_alias.insert(alias.to_string(), address);
        }
    }
    let mut resolved = BTreeMap::new();
    for alias in aliases {
        match by_alias.get(alias) {
            Some(address) => {
                resolved.insert(alias.clone(), *address);
            }
            None if bound(bindings, master, alias) => {
                return Err(StartRefusal::NotASub(alias.clone()));
            }
            None => return Err(StartRefusal::Unbound(alias.clone())),
        }
    }
    Ok(Resolved(resolved))
}

/// Whether the ledger ever bound `alias` under `master`: one of its
/// ordinals, `<master>_s<n>`.
fn bound(bindings: &Bindings, master: &Account, alias: &str) -> bool {
    bindings.aliases(master).iter().any(|a| a.as_str() == alias)
}

/// **The API wallet's standing**: approved by the master, until when, and
/// whether its expiry is near.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Wallet {
    /// When it stops being valid, in ms; `None` when the venue states none.
    pub valid_until_ms: Option<u64>,
    /// Whole days left; `None` with no expiry.
    pub days_left: Option<u64>,
    /// Whether fewer than the declared days remain.
    pub warn: bool,
}

/// Ask the venue whether `agent` is approved by the master, as of `now_ms`.
pub async fn wallet<V: Venue>(
    venue: &V,
    master_address: Address,
    agent: Address,
    now_ms: u64,
    warn_days: u32,
) -> Result<Wallet, StartRefusal> {
    let agents = venue
        .info(json!({"type": "extraAgents", "user": master_address.text()}))
        .await
        .map_err(StartRefusal::Unasked)?;
    let mine = agents
        .as_array()
        .into_iter()
        .flatten()
        .find(|a| a["address"].as_str().and_then(Address::parse) == Some(agent))
        .ok_or(StartRefusal::NotApproved)?;
    let valid_until_ms = mine["validUntil"].as_u64();
    if let Some(until) = valid_until_ms
        && until <= now_ms
    {
        return Err(StartRefusal::Expired(utc(until)));
    }
    let days_left = valid_until_ms.map(|u| (u - now_ms) / 86_400_000);
    Ok(Wallet {
        valid_until_ms,
        days_left,
        warn: days_left.is_some_and(|d| d < u64::from(warn_days)),
    })
}

/// A time in milliseconds as UTC text.
pub fn utc(ms: u64) -> String {
    galata_datawatch::ledger::accounts::utc(ms as i64 * 1_000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::standin::Standin;
    use galata_datawatch::config::Secret;
    use galata_wire::AccountSeen;

    const MASTER: &str = "0x1111111111111111111111111111111111111111";
    const SUB1: &str = "0x2222222222222222222222222222222222222222";
    const SUB2: &str = "0x3333333333333333333333333333333333333333";
    const AGENT: &str = "0x4444444444444444444444444444444444444444";

    fn key() -> FingerprintKey {
        FingerprintKey::new(Secret::new("test-fingerprint-key"))
    }

    fn bindings(subs: &[(&str, u32)]) -> Bindings {
        let master = Account::new("acct").unwrap();
        Bindings::from_seen(subs.iter().map(|(address, ordinal)| AccountSeen {
            master: master.clone(),
            ordinal: *ordinal,
            fingerprint: fingerprint(&key(), address),
            name: None,
        }))
    }

    fn venue(subs: &[&str]) -> Standin {
        let v = Standin::default();
        v.with(|s| s.subs = subs.iter().map(|a| a.to_string()).collect());
        v
    }

    async fn run(v: &Standin, b: &Bindings, aliases: &[&str]) -> Result<Resolved, StartRefusal> {
        let aliases: Vec<String> = aliases.iter().map(|a| a.to_string()).collect();
        resolve(
            v,
            &Account::new("acct").unwrap(),
            Address::parse(MASTER).unwrap(),
            &key(),
            b,
            &aliases,
        )
        .await
    }

    #[tokio::test]
    async fn an_alias_resolves_to_the_sub_account_its_fingerprint_was_bound_to() {
        let b = bindings(&[(SUB1, 1), (SUB2, 2)]);
        let resolved = run(&venue(&[SUB2, SUB1]), &b, &["acct_s1"]).await.unwrap();
        assert_eq!(resolved.0["acct_s1"], Address::parse(SUB1).unwrap());
        assert_eq!(
            format!("{resolved:?}"),
            r#"["acct_s1"]"#,
            "no address prints"
        );
    }

    #[tokio::test]
    async fn an_unbound_alias_and_a_vanished_sub_are_refused_naming_the_alias() {
        let b = bindings(&[(SUB1, 1)]);
        let e = run(&venue(&[SUB1]), &b, &["acct_s2"]).await.unwrap_err();
        assert_eq!(e, StartRefusal::Unbound("acct_s2".into()));
        let e = run(&venue(&[]), &b, &["acct_s1"]).await.unwrap_err();
        assert_eq!(e, StartRefusal::NotASub("acct_s1".into()));
        assert!(!e.to_string().contains("0x"), "{e}");
    }

    #[tokio::test]
    async fn the_wallet_is_checked_and_its_expiry_warned() {
        let v = Standin::default();
        let day = 86_400_000;
        let now = 100 * day;
        let master = Address::parse(MASTER).unwrap();
        let agent = Address::parse(AGENT).unwrap();
        let e = wallet(&v, master, agent, now, 14).await.unwrap_err();
        assert_eq!(e, StartRefusal::NotApproved);
        v.with(|s| s.agents = vec![(AGENT.into(), "galata-exec".into(), now + 10 * day)]);
        let w = wallet(&v, master, agent, now, 14).await.unwrap();
        assert_eq!((w.days_left, w.warn), (Some(10), true));
        let w = wallet(&v, master, agent, now, 7).await.unwrap();
        assert!(!w.warn);
        v.with(|s| s.agents[0].2 = now - 1);
        assert!(matches!(
            wallet(&v, master, agent, now, 14).await,
            Err(StartRefusal::Expired(_))
        ));
        v.with(|s| s.down = true);
        assert!(matches!(
            wallet(&v, master, agent, now, 14).await,
            Err(StartRefusal::Unasked(_))
        ));
    }
}
