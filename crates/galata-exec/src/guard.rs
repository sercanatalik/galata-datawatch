//! **The guard** (`execution-gateway`, "A guard cancels the account's orders
//! when galata-exec stops"; task 6.6b).
//!
//! A process of its own, with an API wallet of its own, so its nonces never
//! meet galata-exec's. It reads galata-exec's heartbeat from the status
//! folder, and while that is older than the declared seconds it cancels every
//! open order on each algo account galata-exec trades. It can sign nothing
//! else: [`Canceller`] builds cancels alone.
//!
//! **On a shared account** (`add-exec-shared-accounts`), one the owner also
//! trades by hand, it cancels each open order whose client id bears a galata
//! mark and no other: an order placed from the desk, a stop among them, still
//! rests. It reads no algo record, and no algo trades a shared account, so
//! the mark it knows there is a client's, with a number galata gave one.

use serde::Serialize;
use serde_json::Value;

use std::collections::{BTreeMap, BTreeSet};

use crate::accounts::Resolved;
use crate::exec::{Assets, Protective, galatas, protective};
use crate::sign::{Action, CancelOne};
use crate::venue::{Signer, Signing, Venue, signing_of};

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

    /// The request cancelling `cancels` on an account signed for as `how`: a
    /// sub-account, or the master where it is declared shared. Cancels alone,
    /// either way.
    pub fn cancels_as(&self, cancels: Vec<CancelOne>, how: Signing) -> Value {
        self.0.request_as(&Action::Cancel { cancels }, how)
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
    /// Each shared account's protective orders, as the guard last read them
    /// while galata-exec was stopped: what it left resting. No size, no
    /// price.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub protective: BTreeMap<String, Protective>,
}

/// **The guard of one venue's accounts.**
pub struct Guard<V: Venue> {
    venue: V,
    canceller: Canceller,
    accounts: Resolved,
    assets: Assets,
    stale_ms: u64,
    /// The shared accounts, by alias: none unless set.
    shared: BTreeSet<String>,
    /// The master's alias, where it is declared shared.
    master: Option<String>,
    /// The dexes galata-exec last reported each account's orders on: read
    /// first. Every declared dex is read whatever this holds.
    known: BTreeMap<String, Vec<String>>,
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
            shared: BTreeSet::new(),
            master: None,
            known: BTreeMap::new(),
            report: GuardReport {
                venue: venue_name.into(),
                ..GuardReport::default()
            },
        }
    }

    /// **The shared accounts among those it guards**, and the master's alias
    /// where the master is one of them. Until this is called every account
    /// is an algo account, and no cancel can be signed for the master.
    pub fn set_shared(&mut self, shared: BTreeSet<String>, master: Option<&str>) {
        self.master = master.filter(|m| shared.contains(*m)).map(str::to_string);
        self.shared = shared;
    }

    /// **Where galata-exec last reported open orders**, by account
    /// (`run::open_dexes`): those dexes are asked for first, so that with a
    /// budget that does not cover every dex at once the orders known of are
    /// the first cancelled.
    pub fn set_known(&mut self, known: BTreeMap<String, Vec<String>>) {
        self.known = known;
    }

    /// The declared dexes in the order `alias` is asked for them.
    fn dexes_first_known(&self, alias: &str) -> Vec<String> {
        let declared = self.assets.dexes();
        let known = self.known.get(alias).map(Vec::as_slice).unwrap_or_default();
        let (mut first, rest): (Vec<String>, Vec<String>) =
            declared.into_iter().partition(|dex| known.contains(dex));
        first.extend(rest);
        first
    }

    /// **One check at `now_ms`** with galata-exec's heartbeat as read (`None`
    /// where its report could not be read): while stale, every open order on
    /// every algo account is cancelled, and on every shared account each one
    /// bearing a galata mark, except a protective one, and no other. What is
    /// protective is read from the venue then, by the function galata-exec
    /// asks (`protective-orders`). How many were cancelled.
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
            // On every dex the account trades, not the main one alone: the
            // ones galata-exec last reported orders on first. A dex that
            // cannot be read (the budget spent, the venue silent) does not
            // keep an algo account's orders on the others from being
            // cancelled; a shared account is left whole until all are read,
            // since which orders are protective is judged across them.
            let shared = self.shared.contains(&alias);
            let mut open = Vec::new();
            let mut unread = None;
            for dex in self.dexes_first_known(&alias) {
                match crate::exec::open_orders_on(&self.venue, sub, &dex).await {
                    Ok(on_dex) => open.extend(on_dex),
                    Err(e) => unread = Some(e),
                }
            }
            if let Some(e) = unread {
                self.report.last_failure = Some((now_ms, e));
                if shared {
                    continue;
                }
            }
            // On a shared account, what was placed by hand still rests, and
            // so does a client's take-profit or stop-loss.
            if shared {
                let read = Protective::of(&open, now_ms);
                if !read.every_kind_read {
                    self.report.last_failure = Some((
                        now_ms,
                        format!(
                            "{alias}: the venue did not state the kind of every client \
                             order: the ones it did not are cancelled as limit orders"
                        ),
                    ));
                }
                self.report.protective.insert(alias.clone(), read);
            }
            let galatas = galatas(BTreeSet::new());
            let mine = |o: &Value| !shared || (galatas(o["cloid"].as_str()) && !protective(o));
            let cancels: Vec<CancelOne> = open
                .iter()
                .filter(|o| mine(o))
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
            let how = signing_of(&alias, sub, self.master.as_deref());
            match self
                .venue
                .exchange(self.canceller.cancels_as(cancels, how))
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
            "acct_s1".to_string(),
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

    // --- The dexes with known orders are read first, and one that cannot
    //     be read does not keep the others' orders (`bound-exec-venue-waits`).

    async fn metered_guard(v: &Standin, share: f64) -> Guard<crate::run::Metered<Standin>> {
        let accounts = Resolved(BTreeMap::from([(
            "acct_s1".to_string(),
            Address::parse(SUB).unwrap(),
        )]));
        let assets = Assets::load(v, &["xyz".to_string()]).await.unwrap();
        let signer = Signer::new(ApiKey::parse(&"cd".repeat(32)).unwrap(), Network::Mainnet);
        let metered = crate::run::Metered::new(v.clone(), share);
        metered.serving();
        Guard::new(
            "hyperliquid",
            metered,
            Canceller::new(signer),
            accounts,
            assets,
            20,
        )
    }

    #[tokio::test]
    async fn with_a_budget_for_one_dex_the_one_with_known_orders_is_cancelled_first() {
        let v = Standin::default();
        v.rest(SUB, Some("0x67610007000000010000000000000001"));
        v.rest_xyz(SUB, Some("0x67610007000000010000000000000002"));
        // 24 a minute: one read of the open orders, and its cancel.
        let mut g = metered_guard(&v, 0.02).await;
        g.set_known(BTreeMap::from([(
            "acct_s1".to_string(),
            vec!["xyz".to_string()],
        )]));
        assert_eq!(g.check(None, 1_000_000).await, 1);
        let left: Vec<_> = v.open_on(SUB).into_iter().filter_map(|o| o.cloid).collect();
        assert_eq!(
            left,
            vec!["0x67610007000000010000000000000001".to_string()],
            "the main dex was not read"
        );
        let (_, why) = g
            .report
            .last_failure
            .clone()
            .expect("the dex not read is reported");
        assert!(why.contains(crate::run::BUDGET_SPENT), "{why}");
    }

    #[tokio::test]
    async fn with_nothing_known_the_declared_order_stands_and_a_full_budget_reads_all() {
        let v = Standin::default();
        v.rest(SUB, Some("0x67610007000000010000000000000001"));
        v.rest_xyz(SUB, Some("0x67610007000000010000000000000002"));
        let mut g = metered_guard(&v, 0.02).await;
        assert_eq!(g.check(None, 1_000_000).await, 1);
        let left: Vec<_> = v.open_on(SUB).into_iter().filter_map(|o| o.cloid).collect();
        assert_eq!(
            left,
            vec!["0x67610007000000010000000000000002".to_string()],
            "the main dex is first"
        );

        let v = Standin::default();
        v.rest(SUB, None);
        v.rest_xyz(SUB, None);
        let mut g = metered_guard(&v, crate::run::guard_share(1, 2)).await;
        assert_eq!(g.check(None, 1_000_000).await, 2);
        assert!(v.open_on(SUB).is_empty());
        assert_eq!(g.report.last_failure, None);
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
            "acct_s1".to_string(),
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

    const MASTER: &str = "0x1111111111111111111111111111111111111111";

    /// A guard of an algo account and of the master declared shared.
    async fn guard_of_both(v: &Standin) -> Guard<Standin> {
        // The venue acts on the master for a request naming no vault.
        v.with(|s| s.master = Some(MASTER.into()));
        let accounts = Resolved(BTreeMap::from([
            ("acct_s1".to_string(), Address::parse(SUB).unwrap()),
            ("acct".to_string(), Address::parse(MASTER).unwrap()),
        ]));
        let assets = Assets::load(v, &["xyz".to_string()]).await.unwrap();
        let signer = Signer::new(ApiKey::parse(&"cd".repeat(32)).unwrap(), Network::Mainnet);
        let mut g = Guard::new(
            "hyperliquid",
            v.clone(),
            Canceller::new(signer),
            accounts,
            assets,
            20,
        );
        g.set_shared(BTreeSet::from(["acct".to_string()]), Some("acct"));
        g
    }

    fn client_cloid(order: &str) -> String {
        galata_wire::client_id::ClientId::derive(1, order)
            .unwrap()
            .to_cloid()
    }

    #[tokio::test]
    async fn a_stale_heartbeat_cancels_the_client_order_and_leaves_the_desk_stop() {
        let v = Standin::default();
        let client = v.rest(MASTER, Some(&client_cloid("o-1")));
        // Placed from the desk: a limit order under a random id, and a stop,
        // which bears none.
        let desk_limit = v.rest(MASTER, Some("0x9f3c00000000000000000000000000ab"));
        let desk_stop = v.rest_stop(MASTER);
        // On the algo account, everything is galata-exec's.
        v.rest(SUB, None);
        let mut g = guard_of_both(&v).await;
        assert_eq!(g.check(Some(100_000), 110_000).await, 0, "a live heartbeat");
        assert_eq!(v.open_on(MASTER).len(), 3);

        assert_eq!(g.check(Some(100_000), 121_000).await, 2, "one on each");
        let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
        assert_eq!(left, vec![desk_limit, desk_stop], "the desk's still rest");
        assert!(!left.contains(&client));
        assert!(
            v.open_on(SUB).is_empty(),
            "an algo account is cleared whole"
        );

        // Repeated while it stays stale: nothing of the desk's is touched.
        assert_eq!(g.check(Some(100_000), 122_000).await, 0);
        assert_eq!(v.open_on(MASTER).len(), 2);
    }

    #[tokio::test]
    async fn the_guard_signs_for_a_shared_master_with_no_vault_and_cancels_alone() {
        let v = Standin::default();
        v.rest(MASTER, Some(&client_cloid("o-1")));
        v.rest(SUB, None);
        let mut g = guard_of_both(&v).await;
        assert_eq!(g.check(None, 1).await, 2);
        let sent = v.with(|s| s.sent.clone());
        assert_eq!(sent.len(), 2);
        assert!(sent.iter().all(|b| b["action"]["type"] == "cancel"));
        let vaults: Vec<&Value> = sent.iter().map(|b| &b["vaultAddress"]).collect();
        assert!(vaults.contains(&&Value::Null), "the master: no vault");
        assert!(
            vaults.contains(&&Value::from(SUB)),
            "the sub-account: named"
        );
    }

    #[tokio::test]
    async fn a_marked_id_with_a_number_galata_never_gave_is_the_desks() {
        let v = Standin::default();
        // The client mark, and a client number nobody holds.
        v.rest(MASTER, Some("0x6763ffff000000000000000000000001"));
        // An algo's mark: the guard reads no algo record, and no algo trades
        // a shared account.
        v.rest(MASTER, Some("0x67610007000000010000000000000001"));
        let mut g = guard_of_both(&v).await;
        assert_eq!(g.check(None, 1).await, 0);
        assert_eq!(v.open_on(MASTER).len(), 2);
    }

    #[tokio::test]
    async fn a_master_not_declared_shared_is_never_signed_for() {
        let v = Standin::default();
        v.rest(SUB, None);
        // The guard as it is built with no shared account declared.
        let mut g = guard(&v).await;
        assert_eq!(g.check(None, 1).await, 1);
        let sent = v.with(|s| s.sent.clone());
        assert!(sent.iter().all(|b| b["vaultAddress"] == SUB));
        // Naming a master that is not among the shared accounts changes
        // nothing: its requests still name a vault.
        let mut g = guard(&v).await;
        g.set_shared(BTreeSet::new(), Some("acct_s1"));
        v.rest(SUB, None);
        assert_eq!(g.check(None, 2).await, 1);
        let sent = v.with(|s| s.sent.clone());
        assert!(sent.iter().all(|b| b["vaultAddress"] == SUB));
    }

    #[tokio::test]
    async fn no_report_at_all_is_stale() {
        let v = Standin::default();
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        assert_eq!(g.check(None, 1).await, 1);
    }

    // --- A client's take-profit or stop-loss outlives galata-exec
    //     (`execution-gateway`, "galata-exec is hung with a client's stop")

    #[tokio::test]
    async fn a_stale_heartbeat_cancels_the_clients_limit_and_leaves_its_stop() {
        let v = Standin::default();
        let limit = v.rest(MASTER, Some(&client_cloid("o-1")));
        let stop = v.rest_trigger(MASTER, &client_cloid("a-stop"));
        let far = v.rest_trigger_xyz(MASTER, &client_cloid("b-stop"));
        // On the algo account nothing is protective, whatever it looks like.
        v.rest_trigger(SUB, &client_cloid("c-stop"));
        let mut g = guard_of_both(&v).await;
        assert_eq!(g.check(Some(100_000), 121_000).await, 2, "one on each");
        let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
        assert_eq!(left, vec![stop, far], "both stops still rest");
        assert!(!left.contains(&limit));
        assert!(v.open_on(SUB).is_empty());

        // What it left is in its own report: a count, the time of the read,
        // and that every kind could be read. No size, no price.
        let report = serde_json::to_value(&g.report).unwrap();
        let read = &report["protective"]["acct"];
        assert_eq!(read["count"], 2);
        assert_eq!(read["read_ms"], 121_000);
        assert_eq!(read["every_kind_read"], true);
        assert_eq!(read.as_object().unwrap().len(), 3);
        assert!(report["protective"].get("acct_s1").is_none());

        // Still stale, checked again: the stops are never touched.
        assert_eq!(g.check(Some(100_000), 122_000).await, 0);
        assert_eq!(v.open_on(MASTER).len(), 2);
        // And through all of it the guard signed cancels alone.
        let sent = v.with(|s| s.sent.clone());
        assert!(!sent.is_empty());
        assert!(sent.iter().all(|b| b["action"]["type"] == "cancel"));
    }

    #[tokio::test]
    async fn the_guard_cancels_a_client_order_whose_kind_the_venue_does_not_state() {
        let v = Standin::default();
        v.rest_unstated(MASTER, &client_cloid("who-knows"));
        let stop = v.rest_trigger(MASTER, &client_cloid("a-stop"));
        let mut g = guard_of_both(&v).await;
        assert_eq!(g.check(None, 5).await, 1);
        let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
        assert_eq!(left, vec![stop]);
        assert!(!g.report.protective["acct"].every_kind_read);
        let (_, why) = g.report.last_failure.clone().expect("reported");
        assert!(why.contains("did not state the kind"), "{why}");
    }

    #[tokio::test]
    async fn the_guard_and_galata_exec_ask_the_same_listing() {
        let v = Standin::default();
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        g.check(None, 1).await;
        let asked = v.with(|s| s.asked.clone());
        assert!(asked.iter().any(|k| k == crate::exec::OPEN_ORDERS));
        assert!(!asked.iter().any(|k| k == "openOrders"), "{asked:?}");
    }
}
