//! **galata-exec on Derive** (`add-derive-algo-execution`, `derive-execution`).
//!
//! Task 7.3: the session key galata-exec trades with, and the subaccounts it
//! trades, by the ledger's aliases.
//!
//! ```text
//!   get_subaccounts --fingerprint each id--> the ledger's bindings --> alias -> id
//!   get_wallets_from_session_key           is the key the declared wallet's
//!   session_keys                           its scopes, its subaccounts, its expiry
//! ```
//!
//! At start a refusal stops galata-exec. Afterwards the same check runs every
//! `key_check_secs`, and a refusal then stops new orders and never cancels
//! ([`KeyGate`]).
//!
//! Task 7.4: each subaccount trades its declared risk universe alone.
//!
//! ```text
//!   get_all_currencies   the venue's universe names, by id
//!   get_subaccount       each declared subaccount's universe     at start
//!   get_instrument       an order's instrument's, asked once     per order
//! ```
//!
//! **Nothing here names an address, a subaccount id or a key**: refusals name
//! aliases and scopes, and the wallet is compared with the venue's list inside
//! [`Http`] alone.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::sync::Mutex;

use galata_datawatch::adapters::derive_xyz::ledger::wallets_named;
use galata_datawatch::adapters::derive_xyz::sign::SessionKey;
use galata_datawatch::config::Secret;
use galata_datawatch::ledger::accounts::{Bindings, FingerprintKey, fingerprint};
use galata_wire::Account;
use serde_json::{Value, json};

use crate::accounts::utc;
use crate::config::Network;
use crate::venue::VenueError;

/// The venue's REST root for a network.
pub fn rest_root(network: Network) -> &'static str {
    match network {
        Network::Mainnet => "https://api.derive.xyz/v3",
        Network::Testnet => "https://testnet.api.derive.xyz/v3",
    }
}

/// What galata-exec asks of Derive.
pub trait DeriveVenue: Send + Sync {
    /// Whether the venue registers the session key to the declared wallet.
    /// The wallet is compared inside, never handed out.
    fn key_on_wallet(&self) -> impl Future<Output = Result<bool, VenueError>> + Send;
    /// A request signed with the session key for the wallet: its `result`.
    fn private(
        &self,
        method: &'static str,
        params: Value,
    ) -> impl Future<Output = Result<Value, VenueError>> + Send;
    /// An unsigned request: its `result`.
    fn public(
        &self,
        method: &'static str,
        params: Value,
    ) -> impl Future<Output = Result<Value, VenueError>> + Send;
    /// The session key's public address, lowercase.
    fn key_address(&self) -> String;
}

/// Derive over HTTPS, signed with one session key for one wallet.
pub struct Http {
    client: reqwest::Client,
    root: String,
    wallet: Secret,
    key: SessionKey,
}

/// Never printed with its wallet or key.
impl std::fmt::Debug for Http {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Http")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl Http {
    /// A client at `root` for `wallet`, signing with `key`.
    pub fn new(root: &str, wallet: Secret, key: SessionKey) -> Http {
        let _ = rustls::crypto::ring::default_provider().install_default();
        Http {
            client: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(10))
                .build()
                .unwrap_or_default(),
            root: root.to_string(),
            wallet,
            key,
        }
    }

    async fn post(
        &self,
        method: &'static str,
        request: reqwest::RequestBuilder,
    ) -> Result<Value, VenueError> {
        let failed = |why: String| VenueError {
            what: method.to_string(),
            why,
        };
        let answer: Value = request
            .send()
            .await
            .map_err(|e| failed(e.without_url().to_string()))?
            .json()
            .await
            .map_err(|e| failed(e.without_url().to_string()))?;
        if let Some(error) = answer.get("error") {
            // The code and message alone: an error's data can name subaccount
            // ids (measured 2026-12-09, 14031).
            return Err(failed(format!(
                "code {}: {}",
                error["code"],
                error["message"].as_str().unwrap_or("")
            )));
        }
        Ok(answer)
    }
}

impl DeriveVenue for Http {
    async fn key_on_wallet(&self) -> Result<bool, VenueError> {
        const METHOD: &str = "public/get_wallets_from_session_key";
        let request = self
            .client
            .post(format!("{}/{METHOD}", self.root))
            .json(&json!({ "public_session_key": self.key.address() }));
        // A key the venue holds no registration of is answered as an error
        // (14026), which `wallets_named` reads as no wallet.
        let answer = request.send().await.map_err(|e| VenueError {
            what: METHOD.into(),
            why: e.without_url().to_string(),
        })?;
        let bytes = answer.bytes().await.map_err(|e| VenueError {
            what: METHOD.into(),
            why: e.without_url().to_string(),
        })?;
        let wallets = wallets_named(&bytes).ok_or_else(|| VenueError {
            what: METHOD.into(),
            why: "an answer naming no wallets".into(),
        })?;
        let wallet = self.wallet.expose().trim();
        Ok(wallets.iter().any(|w| w.eq_ignore_ascii_case(wallet)))
    }

    async fn private(&self, method: &'static str, mut params: Value) -> Result<Value, VenueError> {
        let time = crate::venue::now_ms().to_string();
        if let Some(p) = params.as_object_mut() {
            p.insert(
                "wallet".into(),
                Value::String(self.wallet.expose().to_string()),
            );
        }
        let request = self
            .client
            .post(format!("{}/{method}", self.root))
            .header("X-DeriveWallet", self.wallet.expose())
            .header("X-DeriveTimestamp", &time)
            .header("X-DeriveSignature", self.key.sign(&time))
            .json(&params);
        Ok(self.post(method, request).await?["result"].take())
    }

    async fn public(&self, method: &'static str, params: Value) -> Result<Value, VenueError> {
        let request = self
            .client
            .post(format!("{}/{method}", self.root))
            .json(&params);
        Ok(self.post(method, request).await?["result"].take())
    }

    fn key_address(&self) -> String {
        self.key.address().to_ascii_lowercase()
    }
}

/// Why galata-exec does not trade Derive with its key, at start or after a
/// check. **Never carries an address, a subaccount id or a key.**
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum KeyRefusal {
    /// The venue did not answer a question galata-exec must ask.
    #[error("{0}; galata-exec does not trade what it could not check")]
    Unasked(VenueError),
    /// An alias the ledger has not bound.
    #[error(
        "`{0}` is not bound yet: the ledger has not discovered it among the wallet's \
         subaccounts. Start galata-exec once the ledger names it"
    )]
    Unbound(String),
    /// An alias bound once and no longer listed by the venue.
    #[error("`{0}` is no longer one of the wallet's subaccounts, as the venue lists them")]
    NotASub(String),
    /// The key is not registered to the wallet.
    #[error("galata-exec's session key is not registered to the wallet")]
    NotRegistered,
    /// The venue's answer did not state what galata-exec must check.
    #[error("the venue did not state the session key's {0}, so it could not be checked")]
    Unstated(&'static str),
    /// Scopes beyond trading, or any off-chain scope.
    #[error("galata-exec's session key holds {}, and it trades with order-entry scopes alone", named(.0))]
    Scopes(Vec<String>),
    /// The key reaches subaccounts galata-exec does not declare.
    #[error(
        "galata-exec's session key is not limited to the declared subaccounts: it also reaches \
         {}",
        match .0 { Some(n) => format!("{n} other subaccount(s)"), None => "every subaccount".into() }
    )]
    NotLimited(Option<usize>),
    /// The key does not reach a declared subaccount.
    #[error("galata-exec's session key does not reach {}", named(.0))]
    Unreached(Vec<String>),
    /// The key's expiry has passed.
    #[error("galata-exec's session key expired at {0}")]
    Expired(String),
}

fn named(items: &[String]) -> String {
    items
        .iter()
        .map(|s| format!("`{s}`"))
        .collect::<Vec<_>>()
        .join(", ")
}

/// **The declared subaccounts' ids**, by alias.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Subaccounts(pub BTreeMap<String, u64>);

/// Never printed with its ids.
impl std::fmt::Debug for Subaccounts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_list().entries(self.0.keys()).finish()
    }
}

/// **Resolve each alias** to the id of the subaccount the ledger bound it to
/// under `master`, among those the venue lists for the wallet.
pub async fn resolve<V: DeriveVenue>(
    venue: &V,
    master: &Account,
    key: &FingerprintKey,
    bindings: &Bindings,
    aliases: &[String],
) -> Result<Subaccounts, KeyRefusal> {
    let listed = venue
        .private("private/get_subaccounts", json!({}))
        .await
        .map_err(KeyRefusal::Unasked)?;
    let ids = listed["subaccount_ids"]
        .as_array()
        .ok_or(KeyRefusal::Unstated("subaccounts"))?;
    let mut by_alias = BTreeMap::new();
    for id in ids.iter().filter_map(Value::as_u64) {
        if let Some(alias) = bindings.alias_of(master, &fingerprint(key, &id.to_string())) {
            by_alias.insert(alias.to_string(), id);
        }
    }
    let mut resolved = BTreeMap::new();
    for alias in aliases {
        match by_alias.get(alias) {
            Some(id) => {
                resolved.insert(alias.clone(), *id);
            }
            None if bindings.aliases(master).iter().any(|a| a.as_str() == alias) => {
                return Err(KeyRefusal::NotASub(alias.clone()));
            }
            None => return Err(KeyRefusal::Unbound(alias.clone())),
        }
    }
    Ok(Subaccounts(resolved))
}

/// **The key's standing**: until when, and whether its expiry is near.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KeyStanding {
    /// When it expires, in ms; `None` where the venue states none.
    pub expiry_ms: Option<u64>,
    /// Whole days left; `None` with no expiry.
    pub days_left: Option<u64>,
    /// Whether fewer than the declared days remain.
    pub warn: bool,
}

/// Whether galata-exec trades with a protocol scope: order entry, of any
/// market.
fn trading(scope: &str) -> bool {
    scope == "trade" || scope.starts_with("trade:")
}

/// **Check the key** as of `now_ms`: registered to the wallet, holding
/// trading scopes and no off-chain one, reaching exactly `subaccounts`, and
/// not expired.
pub async fn check_key<V: DeriveVenue>(
    venue: &V,
    subaccounts: &Subaccounts,
    now_ms: u64,
    warn_days: u32,
) -> Result<KeyStanding, KeyRefusal> {
    if !venue.key_on_wallet().await.map_err(KeyRefusal::Unasked)? {
        return Err(KeyRefusal::NotRegistered);
    }
    let answer = venue
        .private("private/session_keys", json!({}))
        .await
        .map_err(KeyRefusal::Unasked)?;
    let ours = venue.key_address();
    let key = answer["public_session_keys"]
        .as_array()
        .ok_or(KeyRefusal::Unstated("registration"))?
        .iter()
        .find(|k| {
            k["public_session_key"]
                .as_str()
                .is_some_and(|a| a.eq_ignore_ascii_case(&ours))
        })
        .ok_or(KeyRefusal::NotRegistered)?;

    let expiry_ms = key["expiry_sec"].as_u64().map(|s| s.saturating_mul(1000));
    if let Some(expiry) = expiry_ms
        && expiry <= now_ms
    {
        return Err(KeyRefusal::Expired(utc(expiry)));
    }

    let scopes = |field: &'static str| -> Result<Vec<String>, KeyRefusal> {
        key[field]
            .as_array()
            .ok_or(KeyRefusal::Unstated("scopes"))?
            .iter()
            .map(|s| {
                s.as_str()
                    .map(str::to_string)
                    .ok_or(KeyRefusal::Unstated("scopes"))
            })
            .collect()
    };
    let mut refused: Vec<String> = scopes("protocol_scopes")?
        .into_iter()
        .filter(|s| !trading(s))
        .collect();
    refused.extend(scopes("offchain_scopes")?);
    if !refused.is_empty() {
        return Err(KeyRefusal::Scopes(refused));
    }

    // A key registered for every subaccount is listed with each of the
    // wallet's current ids, or with none stated: either reaches more than
    // galata-exec declares.
    let Some(reached) = key["subaccount_ids"]
        .as_array()
        .filter(|ids| !ids.is_empty())
    else {
        return Err(KeyRefusal::NotLimited(None));
    };
    let reached: BTreeSet<u64> = reached.iter().filter_map(Value::as_u64).collect();
    let declared: BTreeSet<u64> = subaccounts.0.values().copied().collect();
    let unreached: Vec<String> = subaccounts
        .0
        .iter()
        .filter(|(_, id)| !reached.contains(id))
        .map(|(alias, _)| alias.clone())
        .collect();
    if !unreached.is_empty() {
        return Err(KeyRefusal::Unreached(unreached));
    }
    let others = reached.difference(&declared).count();
    if others > 0 {
        return Err(KeyRefusal::NotLimited(Some(others)));
    }

    let days_left = expiry_ms.map(|e| (e - now_ms) / 86_400_000);
    Ok(KeyStanding {
        expiry_ms,
        days_left,
        warn: days_left.is_some_and(|d| d < u64::from(warn_days)),
    })
}

/// **What the last check of the key found**, for the order path: a new order
/// goes only while the key passes; a cancel never asks.
#[derive(Debug, Default)]
pub struct KeyGate {
    state: Mutex<GateState>,
}

#[derive(Debug, Default, Clone)]
struct GateState {
    standing: Option<KeyStanding>,
    refusal: Option<KeyRefusal>,
    unasked: Option<VenueError>,
}

impl KeyGate {
    /// A gate the start's check passed.
    pub fn passed(standing: KeyStanding) -> KeyGate {
        KeyGate {
            state: Mutex::new(GateState {
                standing: Some(standing),
                ..GateState::default()
            }),
        }
    }

    /// Take a check's outcome. A check the venue did not answer keeps the
    /// last verdict, and is kept to be reported: the key is not known to
    /// have changed.
    pub fn record(&self, outcome: Result<KeyStanding, KeyRefusal>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match outcome {
            Ok(standing) => {
                *state = GateState {
                    standing: Some(standing),
                    ..GateState::default()
                };
            }
            Err(KeyRefusal::Unasked(why)) => state.unasked = Some(why),
            Err(refusal) => {
                state.refusal = Some(refusal);
                state.unasked = None;
            }
        }
    }

    /// Whether a new order may go at `now_ms`: refused, naming why, after a
    /// check that failed, or once the last known expiry has passed.
    pub fn new_order(&self, now_ms: u64) -> Result<(), KeyRefusal> {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(refusal) = &state.refusal {
            return Err(refusal.clone());
        }
        match state.standing {
            Some(KeyStanding {
                expiry_ms: Some(expiry),
                ..
            }) if expiry <= now_ms => Err(KeyRefusal::Expired(utc(expiry))),
            Some(_) => Ok(()),
            None => Err(KeyRefusal::Unstated("standing")),
        }
    }

    /// The last standing, the refusal in force, and the last check the venue
    /// did not answer, for the status.
    pub fn report(&self) -> (Option<KeyStanding>, Option<KeyRefusal>, Option<VenueError>) {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        (state.standing, state.refusal.clone(), state.unasked.clone())
    }
}

/// **Check the key again every `every`**, into `gate`, until `stop` resolves.
pub async fn watch_key<V: DeriveVenue>(
    venue: &V,
    subaccounts: &Subaccounts,
    warn_days: u32,
    every: std::time::Duration,
    gate: &KeyGate,
    stop: impl Future<Output = ()>,
) {
    tokio::pin!(stop);
    let mut tick = tokio::time::interval(every);
    tick.tick().await;
    loop {
        tokio::select! {
            _ = &mut stop => return,
            _ = tick.tick() => {
                let now = crate::venue::now_ms();
                gate.record(check_key(venue, subaccounts, now, warn_days).await);
            }
        }
    }
}

/// Why a subaccount or an order is outside its declared risk universe.
/// **Never carries a subaccount id.**
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UniverseRefusal {
    /// The venue did not answer a question galata-exec must ask.
    #[error("{0}; galata-exec does not trade what it could not check")]
    Unasked(VenueError),
    /// The venue's answer did not state what galata-exec must check.
    #[error("the venue did not state {0}, so it could not be checked")]
    Unstated(String),
    /// The venue places a declared subaccount in another universe.
    #[error("`{alias}` is declared `{declared}`, and the venue places it in `{stated}`")]
    Subaccount {
        /// The subaccount's alias.
        alias: String,
        /// The universe its configuration declares.
        declared: String,
        /// The universe the venue states.
        stated: String,
    },
    /// An order for an instrument of another universe.
    #[error(
        "{instrument} is in the `{universe}` universe, and `{alias}` trades `{declared}` alone"
    )]
    Instrument {
        /// The order's instrument.
        instrument: String,
        /// The instrument's universe, as the venue states it.
        universe: String,
        /// The subaccount's alias.
        alias: String,
        /// The subaccount's universe.
        declared: String,
    },
}

/// **Each declared subaccount's risk universe**, as the venue confirmed it at
/// start, and each instrument's, as the venue states it: an order is sent
/// only where the two are the same (D2).
#[derive(Debug)]
pub struct Universes {
    /// The venue's universe names, by `risk_universe_id`.
    names: BTreeMap<u64, String>,
    /// Each alias's universe.
    of: BTreeMap<String, String>,
    /// Each instrument's `risk_universe_id`, once asked. A universe is the
    /// currency's (`design/measured.md`), so an answer is kept.
    instruments: Mutex<BTreeMap<String, u64>>,
}

impl Universes {
    fn name(&self, id: u64) -> Result<&str, UniverseRefusal> {
        self.names
            .get(&id)
            .map(String::as_str)
            .ok_or_else(|| UniverseRefusal::Unstated(format!("the name of risk universe {id}")))
    }

    /// An alias's universe, for the status.
    pub fn of(&self, alias: &str) -> Option<&str> {
        self.of.get(alias).map(String::as_str)
    }

    /// **Whether an order for `instrument` may go on `alias`**: refused,
    /// naming the instrument and both universes, where they differ. Asks the
    /// venue once per instrument.
    pub async fn admit<V: DeriveVenue>(
        &self,
        venue: &V,
        alias: &str,
        instrument: &str,
    ) -> Result<(), UniverseRefusal> {
        let declared = self
            .of(alias)
            .ok_or_else(|| UniverseRefusal::Unstated(format!("the universe of `{alias}`")))?;
        let known = self
            .instruments
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(instrument)
            .copied();
        let id = match known {
            Some(id) => id,
            None => {
                let answer = venue
                    .public(
                        "public/get_instrument",
                        json!({ "instrument_name": instrument }),
                    )
                    .await
                    .map_err(UniverseRefusal::Unasked)?;
                let id = answer["risk_universe_id"].as_u64().ok_or_else(|| {
                    UniverseRefusal::Unstated(format!("the universe of {instrument}"))
                })?;
                self.instruments
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .insert(instrument.to_string(), id);
                id
            }
        };
        let universe = self.name(id)?;
        if universe == declared {
            Ok(())
        } else {
            Err(UniverseRefusal::Instrument {
                instrument: instrument.to_string(),
                universe: universe.to_string(),
                alias: alias.to_string(),
                declared: declared.to_string(),
            })
        }
    }
}

/// **Check each subaccount's universe** at start: the venue's
/// `risk_universe_id` for it, by the venue's own names, against `declared`
/// (alias to universe, as the configuration states it).
pub async fn check_universes<V: DeriveVenue>(
    venue: &V,
    subaccounts: &Subaccounts,
    declared: &BTreeMap<String, String>,
) -> Result<Universes, UniverseRefusal> {
    let currencies = venue
        .public("public/get_all_currencies", json!({}))
        .await
        .map_err(UniverseRefusal::Unasked)?;
    let mut names = BTreeMap::new();
    for manager in currencies
        .as_array()
        .ok_or_else(|| UniverseRefusal::Unstated("its currencies".into()))?
        .iter()
        .flat_map(|c| c["managers"].as_array().into_iter().flatten())
    {
        if let (Some(id), Some(name)) = (
            manager["risk_universe_id"].as_u64(),
            manager["risk_universe_name"].as_str(),
        ) {
            names.insert(id, name.to_string());
        }
    }
    let mut universes = Universes {
        names,
        of: BTreeMap::new(),
        instruments: Mutex::default(),
    };
    for (alias, id) in &subaccounts.0 {
        let wanted = declared
            .get(alias)
            .ok_or_else(|| UniverseRefusal::Unstated(format!("the universe of `{alias}`")))?;
        let answer = venue
            .private("private/get_subaccount", json!({ "subaccount_id": id }))
            .await
            .map_err(UniverseRefusal::Unasked)?;
        let stated = answer["risk_universe_id"]
            .as_u64()
            .ok_or_else(|| UniverseRefusal::Unstated(format!("the universe of `{alias}`")))?;
        let stated = universes.name(stated)?;
        if stated != wanted {
            return Err(UniverseRefusal::Subaccount {
                alias: alias.clone(),
                declared: wanted.clone(),
                stated: stated.to_string(),
            });
        }
        universes.of.insert(alias.clone(), wanted.clone());
    }
    Ok(universes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_standin::DeriveStandin;
    use galata_wire::AccountSeen;

    const DAY: u64 = 86_400_000;
    const NOW: u64 = 1_796_000_000_000;
    const S4: u64 = 125_903;
    const S5: u64 = 125_904;
    const S3: u64 = 125_902;

    fn fp() -> FingerprintKey {
        FingerprintKey::new(Secret::new("test-fingerprint-key"))
    }

    fn master() -> Account {
        Account::new("purse").unwrap()
    }

    fn bindings(subs: &[(u64, u32)]) -> Bindings {
        Bindings::from_seen(subs.iter().map(|(id, ordinal)| AccountSeen {
            master: master(),
            ordinal: *ordinal,
            fingerprint: fingerprint(&fp(), &id.to_string()),
            name: None,
        }))
    }

    fn aliases(of: &[&str]) -> Vec<String> {
        of.iter().map(|a| a.to_string()).collect()
    }

    /// The wallet's three subaccounts, purse_s4 and purse_s5 bound; the key
    /// limited to those two, trading alone, ninety days left.
    fn standin() -> DeriveStandin {
        let v = DeriveStandin::default();
        v.with(|s| {
            s.subaccounts = vec![S3, S4, S5];
            s.set_key(
                &["trade:orderbook:all"],
                &[],
                Some(&[S4, S5]),
                (NOW + 90 * DAY) / 1000,
            );
        });
        v
    }

    async fn declared(v: &DeriveStandin) -> Subaccounts {
        let b = bindings(&[(S3, 3), (S4, 4), (S5, 5)]);
        resolve(v, &master(), &fp(), &b, &aliases(&["purse_s4", "purse_s5"]))
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn aliases_resolve_to_the_ids_the_ledger_bound_and_never_print_them() {
        let v = standin();
        let subs = declared(&v).await;
        assert_eq!((subs.0["purse_s4"], subs.0["purse_s5"]), (S4, S5));
        assert_eq!(format!("{subs:?}"), r#"["purse_s4", "purse_s5"]"#);
    }

    /// execution-gateway, "A new Derive subaccount".
    #[tokio::test]
    async fn a_subaccount_the_ledger_has_not_bound_is_refused_by_alias() {
        let v = standin();
        let b = bindings(&[(S3, 3), (S5, 5)]);
        let e = resolve(&v, &master(), &fp(), &b, &aliases(&["purse_s4"]))
            .await
            .unwrap_err();
        assert_eq!(e, KeyRefusal::Unbound("purse_s4".into()));
        assert!(e.to_string().contains("`purse_s4` is not bound yet"), "{e}");
        v.with(|s| s.subaccounts = vec![S3, S5]);
        let b = bindings(&[(S3, 3), (S4, 4), (S5, 5)]);
        let e = resolve(&v, &master(), &fp(), &b, &aliases(&["purse_s4"]))
            .await
            .unwrap_err();
        assert_eq!(e, KeyRefusal::NotASub("purse_s4".into()));
    }

    /// derive-execution, "A key limited to the declared subaccounts".
    #[tokio::test]
    async fn a_key_limited_to_the_declared_subaccounts_passes() {
        let v = standin();
        let subs = declared(&v).await;
        let standing = check_key(&v, &subs, NOW, 14).await.unwrap();
        assert_eq!((standing.days_left, standing.warn), (Some(90), false));
        // `trade:all` is order entry too, as the owner's site registers it.
        v.with(|s| {
            s.set_key(
                &["trade:all"],
                &[],
                Some(&[S5, S4]),
                (NOW + 10 * DAY) / 1000,
            )
        });
        let standing = check_key(&v, &subs, NOW, 14).await.unwrap();
        assert_eq!((standing.days_left, standing.warn), (Some(10), true));
    }

    /// derive-execution, "A key registered for every subaccount".
    #[tokio::test]
    async fn a_key_for_every_subaccount_is_refused_as_not_limited() {
        let v = standin();
        let subs = declared(&v).await;
        // The venue expands "every subaccount" to the wallet's current list.
        v.with(|s| s.set_key(&["trade:all"], &[], Some(&[S3, S4, S5]), (NOW + DAY) / 1000));
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert_eq!(e, KeyRefusal::NotLimited(Some(1)));
        assert!(
            e.to_string()
                .contains("not limited to the declared subaccounts"),
            "{e}"
        );
        v.with(|s| s.set_key(&["trade:all"], &[], None, (NOW + DAY) / 1000));
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert_eq!(e, KeyRefusal::NotLimited(None));
        v.with(|s| s.set_key(&["trade:all"], &[], Some(&[S4]), (NOW + DAY) / 1000));
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert_eq!(e, KeyRefusal::Unreached(vec!["purse_s5".into()]));
        assert!(!e.to_string().contains(&S4.to_string()), "{e}");
    }

    /// derive-execution, "A key that can withdraw".
    #[tokio::test]
    async fn a_scope_beyond_trading_or_any_off_chain_scope_is_refused_by_name() {
        let v = standin();
        let subs = declared(&v).await;
        v.with(|s| {
            s.set_key(
                &["trade:orderbook:all", "withdraw"],
                &[],
                Some(&[S4, S5]),
                (NOW + DAY) / 1000,
            )
        });
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert_eq!(e, KeyRefusal::Scopes(vec!["withdraw".into()]));
        assert!(e.to_string().contains("`withdraw`"), "{e}");
        v.with(|s| {
            s.set_key(
                &["trade:all"],
                &["account_info"],
                Some(&[S4, S5]),
                (NOW + DAY) / 1000,
            )
        });
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert_eq!(e, KeyRefusal::Scopes(vec!["account_info".into()]));
    }

    #[tokio::test]
    async fn an_expired_unregistered_or_unanswered_key_is_refused() {
        let v = standin();
        let subs = declared(&v).await;
        v.with(|s| s.set_key(&["trade:all"], &[], Some(&[S4, S5]), (NOW - DAY) / 1000));
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert!(matches!(e, KeyRefusal::Expired(_)), "{e}");
        v.with(|s| s.key_on_wallet = false);
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert_eq!(e, KeyRefusal::NotRegistered);
        v.with(|s| {
            s.key_on_wallet = true;
            s.unanswered = true;
        });
        let e = check_key(&v, &subs, NOW, 14).await.unwrap_err();
        assert!(matches!(e, KeyRefusal::Unasked(_)), "{e}");
    }

    /// derive-execution, "A scope added while running": new orders are
    /// refused naming the scope; cancels never ask the gate.
    #[tokio::test(start_paused = true)]
    async fn a_scope_added_while_running_stops_new_orders_at_the_next_check() {
        let v = standin();
        let subs = declared(&v).await;
        let gate = KeyGate::passed(check_key(&v, &subs, NOW, 14).await.unwrap());
        assert!(gate.new_order(NOW).is_ok());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let every = std::time::Duration::from_secs(300);
        let watch = watch_key(&v, &subs, 14, every, &gate, async {
            let _ = stopped.await;
        });
        let added = async {
            v.with(|s| {
                s.set_key(
                    &["trade:orderbook:all", "transfer"],
                    &[],
                    Some(&[S4, S5]),
                    (crate::venue::now_ms() + 90 * DAY) / 1000,
                )
            });
            tokio::time::sleep(every + std::time::Duration::from_secs(1)).await;
            let refused = gate.new_order(NOW).unwrap_err();
            let _ = stop.send(());
            refused
        };
        let ((), refused) = tokio::join!(watch, added);
        assert_eq!(refused, KeyRefusal::Scopes(vec!["transfer".into()]));
    }

    const NVDA_CALL: &str = "NVDA-20261218-200-C";

    fn declared_universes() -> BTreeMap<String, String> {
        [("purse_s4", "PRIME"), ("purse_s5", "RWA")]
            .map(|(a, u)| (a.to_string(), u.to_string()))
            .into()
    }

    /// The stand-in with purse_s4 PRIME and purse_s5 RWA, as the venue
    /// states them, and an instrument of three universes.
    fn placed() -> DeriveStandin {
        let v = standin();
        v.with(|s| {
            s.universes = [(S3, 1), (S4, 1), (S5, 4)].into();
            s.instruments = [
                ("ETH-PERP".to_string(), 1),
                ("SOL-PERP".to_string(), 3),
                (NVDA_CALL.to_string(), 4),
            ]
            .into();
        });
        v
    }

    /// derive-execution, "An RWA option on the PRIME subaccount".
    #[tokio::test]
    async fn an_order_outside_its_subaccounts_universe_is_refused_before_anything_is_sent() {
        let v = placed();
        let subs = declared(&v).await;
        let u = check_universes(&v, &subs, &declared_universes())
            .await
            .unwrap();
        assert_eq!(
            (u.of("purse_s4"), u.of("purse_s5")),
            (Some("PRIME"), Some("RWA"))
        );
        v.with(|s| s.asked.clear());

        let e = u.admit(&v, "purse_s4", NVDA_CALL).await.unwrap_err();
        let why = e.to_string();
        assert!(
            why.contains(NVDA_CALL) && why.contains("`RWA`") && why.contains("`PRIME`"),
            "{why}"
        );
        // Crypto, and still not PRIME's: the venue's universe, not galata's.
        assert!(matches!(
            u.admit(&v, "purse_s4", "SOL-PERP").await,
            Err(UniverseRefusal::Instrument { .. })
        ));
        u.admit(&v, "purse_s4", "ETH-PERP").await.unwrap();
        u.admit(&v, "purse_s5", NVDA_CALL).await.unwrap();
        // Nothing private was sent, and each instrument was asked once.
        let asked = v.with(|s| s.asked.clone());
        assert_eq!(asked, ["public/get_instrument"; 3], "{asked:?}");
        // An instrument the venue does not list is not sent either.
        assert!(matches!(
            u.admit(&v, "purse_s4", "ETH-PERP-NOT").await,
            Err(UniverseRefusal::Unasked(_))
        ));
    }

    /// derive-execution, "A subaccount under another manager".
    #[tokio::test]
    async fn a_subaccount_the_venue_places_in_another_universe_stops_the_start() {
        let v = placed();
        let subs = declared(&v).await;
        v.with(|s| s.universes.insert(S5, 1));
        let e = check_universes(&v, &subs, &declared_universes())
            .await
            .unwrap_err();
        assert_eq!(
            e,
            UniverseRefusal::Subaccount {
                alias: "purse_s5".into(),
                declared: "RWA".into(),
                stated: "PRIME".into(),
            }
        );
        let why = e.to_string();
        assert!(
            why.contains("`purse_s5`") && why.contains("`RWA`") && why.contains("`PRIME`"),
            "{why}"
        );
        assert!(!why.contains(&S5.to_string()), "{why}");
        // A universe the venue does not name is not taken for any.
        v.with(|s| s.universes.insert(S5, 9));
        assert!(matches!(
            check_universes(&v, &subs, &declared_universes()).await,
            Err(UniverseRefusal::Unstated(_))
        ));
        v.with(|s| s.unanswered = true);
        assert!(matches!(
            check_universes(&v, &subs, &declared_universes()).await,
            Err(UniverseRefusal::Unasked(_))
        ));
    }

    #[test]
    fn an_unanswered_check_keeps_the_last_verdict_and_an_expiry_still_stops_new_orders() {
        let gate = KeyGate::passed(KeyStanding {
            expiry_ms: Some(NOW + DAY),
            days_left: Some(1),
            warn: true,
        });
        gate.record(Err(KeyRefusal::Unasked(VenueError {
            what: "private/session_keys".into(),
            why: "timed out".into(),
        })));
        assert!(gate.new_order(NOW).is_ok());
        assert!(gate.report().2.is_some());
        assert!(matches!(
            gate.new_order(NOW + DAY),
            Err(KeyRefusal::Expired(_))
        ));
    }
}
