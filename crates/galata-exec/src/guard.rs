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
use crate::exec::{Assets, Protective, galatas, protective, recorded_live, twaps_to_cancel};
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

    /// **The request stopping one running TWAP** (`twap-orders`): the venue's
    /// TWAP cancel, which places nothing.
    pub fn twap_cancel_as(&self, asset: u32, twap_id: u64, how: Signing) -> Value {
        self.0.request_as(
            &Action::TwapCancel {
                a: asset,
                t: twap_id,
            },
            how,
        )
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
    /// The reads of galata-exec's report that failed since the guard
    /// started; each left the heartbeat as last read.
    pub heartbeat_reads_failed: u64,
    /// When it last cancelled because galata-exec had stopped, and how many.
    pub last_cancelled: Option<(u64, usize)>,
    /// Its last failure, with its time.
    pub last_failure: Option<(u64, String)>,
    /// Each shared account's protective orders, as the guard last read them
    /// while galata-exec was stopped: what it left resting. No size, no
    /// price.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub protective: BTreeMap<String, Protective>,
    /// **When it last stopped running TWAPs galata recorded, and how many**
    /// (`twap-orders`), while galata-exec was stopped.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_twaps_cancelled: Option<(u64, usize)>,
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
    /// **galata's TWAP records** as last read from the bus, or why they
    /// could not be (`twap-orders`, design D2). Unread until set.
    twap_records: Result<Vec<galata_wire::exec::TwapRecord>, String>,
    /// The TWAPs it has stopped, or the venue said were no longer running:
    /// never asked again.
    twaps_done: BTreeSet<u64>,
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
            twap_records: Err("galata's TWAP records have not been read".into()),
            twaps_done: BTreeSet::new(),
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

    /// **galata's TWAP records**, as just read from the bus, or why they could
    /// not be: what tells galata's running TWAPs from ones placed by hand.
    pub fn set_twap_records(&mut self, read: Result<Vec<galata_wire::exec::TwapRecord>, String>) {
        self.twap_records = read;
    }

    /// **Stop the running TWAPs galata recorded on the shared account
    /// `alias`** (`twap-orders`, "The safety paths treat a recorded TWAP as
    /// galata's"): each by the venue's TWAP cancel. A TWAP placed by hand
    /// runs on. How many were stopped.
    async fn cancel_twaps(&mut self, alias: &str, sub: crate::sign::Address, now_ms: u64) -> usize {
        let recorded = self
            .twap_records
            .as_ref()
            .ok()
            .map(|records| recorded_live(records, &self.report.venue, alias, now_ms));
        // No read of the venue's running TWAPs is known yet (task 1.1).
        let chosen = match twaps_to_cancel(None, recorded.as_ref()) {
            Ok(chosen) => chosen,
            Err(why) => {
                let read = self
                    .twap_records
                    .as_ref()
                    .err()
                    .cloned()
                    .unwrap_or_default();
                self.report.last_failure = Some((now_ms, format!("{alias}: {why} ({read})")));
                return 0;
            }
        };
        let how = signing_of(alias, sub, self.master.as_deref());
        let mut stopped = 0;
        for (twap_id, coin) in chosen {
            if self.twaps_done.contains(&twap_id) {
                continue;
            }
            let Some((asset, _)) = self.assets.of(&coin) else {
                self.report.last_failure =
                    Some((now_ms, format!("{alias}: the venue lists no {coin}")));
                continue;
            };
            match self
                .venue
                .exchange(self.canceller.twap_cancel_as(asset, twap_id, how))
                .await
            {
                Ok(answer) if answer["status"] == "ok" => {
                    // Stopped, or already not running: asked no more.
                    self.twaps_done.insert(twap_id);
                    if answer["response"]["data"]["status"] == "success" {
                        stopped += 1;
                    }
                }
                Ok(answer) => {
                    self.report.last_failure =
                        Some((now_ms, format!("{alias}: {}", answer["response"])));
                }
                Err(e) => self.report.last_failure = Some((now_ms, e.to_string())),
            }
        }
        stopped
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

    /// [`Guard::check`], given at most `limit`. A check that takes longer is
    /// left where it is, said as the guard's last failure, and the next one
    /// starts at the next tick: the guard's report is written after every
    /// tick, so a check the venue holds up never makes a working guard read
    /// as stopped (GAL-52). Each request already gives up after its own
    /// timeout and a short wait for the budget; this bounds the whole round.
    pub async fn check_within(
        &mut self,
        heartbeat_ms: Option<u64>,
        now_ms: u64,
        limit: std::time::Duration,
    ) -> usize {
        match tokio::time::timeout(limit, self.check(heartbeat_ms, now_ms)).await {
            Ok(cancelled) => cancelled,
            Err(_) => {
                self.report.last_failure = Some((
                    now_ms,
                    format!(
                        "a check took longer than {} s and was left; the next starts at once",
                        limit.as_secs()
                    ),
                ));
                0
            }
        }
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
        let mut twaps = 0;
        for (alias, sub) in self.accounts.0.clone() {
            // galata's running TWAPs there first: a TWAP keeps trading on
            // its own, and no order read is needed to stop it.
            if self.shared.contains(&alias) {
                twaps += self.cancel_twaps(&alias, sub, now_ms).await;
            }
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
        if twaps > 0 {
            self.report.last_twaps_cancelled = Some((now_ms, twaps));
        }
        cancelled + twaps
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

    // --- A check the venue holds up is bounded, so the guard keeps
    //     reporting (GAL-52).

    /// The stand-in, except that the open-orders read never answers.
    #[derive(Clone)]
    struct Holding(Standin);

    impl Venue for Holding {
        async fn info(
            &self,
            body: serde_json::Value,
        ) -> Result<serde_json::Value, crate::venue::VenueError> {
            if body["type"] == crate::exec::OPEN_ORDERS {
                std::future::pending::<()>().await;
            }
            self.0.info(body).await
        }

        async fn exchange(
            &self,
            body: serde_json::Value,
        ) -> Result<serde_json::Value, crate::venue::VenueError> {
            self.0.exchange(body).await
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_check_the_venue_holds_up_ends_at_its_limit_and_says_so() {
        let v = Standin::default();
        let accounts = Resolved(BTreeMap::from([(
            "acct_s1".to_string(),
            Address::parse(SUB).unwrap(),
        )]));
        let assets = Assets::load(&v, &[]).await.unwrap();
        let signer = Signer::new(ApiKey::parse(&"cd".repeat(32)).unwrap(), Network::Mainnet);
        let mut g = Guard::new(
            "hyperliquid",
            Holding(v),
            Canceller::new(signer),
            accounts,
            assets,
            20,
        );
        let limit = std::time::Duration::from_secs(45);
        let began = tokio::time::Instant::now();
        // A stale heartbeat: the guard reads the account's orders, and the
        // venue never answers.
        let cancelled = g.check_within(None, 1_000_000, limit).await;
        assert_eq!(cancelled, 0);
        assert_eq!(began.elapsed(), limit, "it ends at its limit, not later");
        assert_eq!(
            g.report.checked_ms, 1_000_000,
            "the check is still said to have happened"
        );
        let (at, why) = g.report.last_failure.clone().expect("the overrun is said");
        assert_eq!(at, 1_000_000);
        assert!(why.contains("longer than 45 s"), "{why}");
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

    fn twap_record(twap_id: u64, recorded_ms: u64) -> galata_wire::exec::TwapRecord {
        galata_wire::exec::TwapRecord {
            venue: galata_wire::Venue::new("hyperliquid").unwrap(),
            alias: galata_wire::Account::new("acct").unwrap(),
            twap_id,
            client: "mcp".into(),
            cloid: client_cloid("tw-1"),
            strategy: "hyperliquid".into(),
            ticker: galata_wire::Ticker::new("BTC").unwrap(),
            dex: None,
            recorded_micros: (recorded_ms * 1000) as i64,
        }
    }

    #[tokio::test]
    async fn the_guard_stops_galatas_recorded_twaps_once_and_leaves_a_hand_one() {
        let v = Standin::default();
        let master = MASTER.to_lowercase();
        // galata's TWAP 71, an older record whose TWAP ended long ago (72),
        // and one started on the venue's own site (99).
        v.with(|s| {
            s.twaps
                .insert(master.clone(), vec![(71, 0), (72, 0), (99, 0)]);
        });
        let now = 10 * crate::exec::TWAP_RECORD_LIVE_MS;
        let mut g = guard_of_both(&v).await;
        g.set_twap_records(Ok(vec![
            twap_record(71, now - 60_000),
            twap_record(72, now - crate::exec::TWAP_RECORD_LIVE_MS - 1),
        ]));
        assert_eq!(g.check(None, now).await, 1);
        let running: Vec<u64> = v.with(|s| s.twaps[&master].iter().map(|t| t.0).collect());
        assert_eq!(
            running,
            vec![72, 99],
            "71 stopped; the hand one and the ended record left"
        );
        let twap_cancels = |v: &Standin| {
            v.with(|s| {
                s.sent
                    .iter()
                    .filter(|b| b["action"]["type"] == "twapCancel")
                    .cloned()
                    .collect::<Vec<Value>>()
            })
        };
        let sent = twap_cancels(&v);
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["action"]["t"], 71);
        assert!(sent[0]["vaultAddress"].is_null(), "the master: no vault");
        assert_eq!(g.report.last_twaps_cancelled, Some((now, 1)));
        // Not asked again on the next stale check.
        g.check(None, now + 5_000).await;
        assert_eq!(twap_cancels(&v).len(), 1);
    }

    #[tokio::test]
    async fn with_the_records_unreadable_the_guard_says_so_and_still_cancels_orders() {
        let v = Standin::default();
        v.rest(MASTER, Some(&client_cloid("o-1")));
        v.with(|s| s.twaps.insert(MASTER.to_lowercase(), vec![(71, 0)]));
        let mut g = guard_of_both(&v).await;
        g.set_twap_records(Err("the bus could not be reached".into()));
        assert_eq!(g.check(None, 1).await, 1, "the client's order is cancelled");
        let (_, why) = g.report.last_failure.clone().unwrap();
        assert!(why.contains("may still be running"), "{why}");
        assert!(why.contains("the bus could not be reached"), "{why}");
        // Nothing tells the TWAP apart, and no read finds it: it runs on, said.
        assert_eq!(v.with(|s| s.twaps[&MASTER.to_lowercase()].len()), 1);
    }

    #[tokio::test]
    async fn the_guard_places_nothing_and_starts_no_twap() {
        // Its signer builds two requests: cancels, and the TWAP cancel.
        let v = Standin::default();
        let g = guard_of_both(&v).await;
        let how = crate::venue::Signing::Master;
        let one = g.canceller.twap_cancel_as(0, 71, how);
        assert_eq!(one["action"]["type"], "twapCancel");
        let two = g.canceller.cancels_as(vec![CancelOne { a: 0, o: 1 }], how);
        assert_eq!(two["action"]["type"], "cancel");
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

    // --- A read of galata-exec's report that fails is not a stale
    //     heartbeat (`guard-keeps-last-heartbeat`).

    fn beat_dir(name: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(format!("guard-beat-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        crate::run::write_status(
            &dir,
            &crate::run::exec_status("hyperliquid"),
            &serde_json::json!({"heartbeat_ms": 100_000}),
        )
        .unwrap();
        dir
    }

    fn report_gone(dir: &std::path::Path) {
        std::fs::remove_file(dir.join(crate::run::exec_status("hyperliquid"))).unwrap();
    }

    #[tokio::test]
    async fn one_failed_read_of_the_report_cancels_nothing() {
        let v = Standin::default();
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        let dir = beat_dir("one");
        let mut beats = crate::run::HeartbeatReader::default();
        let beat = beats.read(&dir, "hyperliquid");
        assert_eq!(g.check(beat, 105_000).await, 0);
        // The file missing, as it is to another container mid-replacement.
        report_gone(&dir);
        let beat = beats.read(&dir, "hyperliquid");
        assert_eq!(
            g.check(beat, 110_000).await,
            0,
            "the kept heartbeat is ten seconds old"
        );
        assert!(!g.report.stale);
        assert_eq!(v.open_on(SUB).len(), 1);
        assert_eq!(beats.failed(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_report_that_stays_unreadable_cancels_once_the_kept_heartbeat_is_stale() {
        let v = Standin::default();
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        let dir = beat_dir("stays");
        let mut beats = crate::run::HeartbeatReader::default();
        beats.read(&dir, "hyperliquid");
        report_gone(&dir);
        let beat = beats.read(&dir, "hyperliquid");
        assert_eq!(g.check(beat, 119_000).await, 0, "nineteen seconds old");
        let beat = beats.read(&dir, "hyperliquid");
        assert_eq!(g.check(beat, 121_000).await, 1, "twenty-one seconds old");
        assert!(g.report.stale);
        assert!(v.open_on(SUB).is_empty());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn a_guard_that_never_read_a_heartbeat_judges_it_stale() {
        let v = Standin::default();
        v.rest(SUB, None);
        let mut g = guard(&v).await;
        let dir = beat_dir("never");
        report_gone(&dir);
        let mut beats = crate::run::HeartbeatReader::default();
        let beat = beats.read(&dir, "hyperliquid");
        assert_eq!(beat, None);
        assert_eq!(g.check(beat, 1).await, 1);
        std::fs::remove_dir_all(dir).unwrap();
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
