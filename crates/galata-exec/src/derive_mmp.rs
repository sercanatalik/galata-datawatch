//! **Derive's market-maker protection, as galata-exec reads it**
//! (`add-derive-algo-execution`, task 7.5, design D5).
//!
//! The owner sets MMP per subaccount and currency: a traded-amount and a
//! net-delta limit over an interval, which freeze the currency's MMP orders
//! when passed. Setting or resetting it needs `trade:all`, which galata-exec's
//! key must not need, and galata-exec never asks for either: **a trip needs a
//! person**.
//!
//! ```text
//!   algo records' scope   the currencies each subaccount trades
//!   get_mmp_config        each one's limits and whether it is frozen
//!                         at start: no limit set -> galata-exec does not start
//!                         on an interval, into MmpGate: frozen or unset ->
//!                         no new order in that currency; cancels never ask
//! ```
//!
//! The venue answers one row per currency set, `{currency, is_frozen,
//! mmp_amount_limit, mmp_delta_limit, mmp_interval, mmp_frozen_time,
//! mmp_unfreeze_time}`, and no row for a currency never set (measured
//! 2026-12-10 with the exec key).

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::str::FromStr;
use std::sync::Mutex;

use galata_wire::exec::checks::underlying;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::derive::{DeriveVenue, Subaccounts};
use crate::venue::VenueError;

/// The venue's name for galata-exec on Derive.
const VENUE: &str = "derive-xyz";

/// **The currency an instrument's MMP counts in**: an option's or a
/// perpetual's underlying, or a name's first part.
pub fn currency_of(instrument: &str) -> &str {
    underlying(instrument).unwrap_or_else(|| instrument.split('-').next().unwrap_or(instrument))
}

/// **The currencies each declared subaccount trades**, from the algo records
/// as galata-markets keeps them (`venue` and `alias`): each record on
/// `derive-xyz` and a declared alias, each Derive scope entry's chain or
/// ticker. A disabled record counts too: MMP must be set before it is
/// enabled.
pub fn traded_currencies(
    records: &BTreeMap<String, Value>,
    aliases: &[String],
) -> BTreeMap<String, BTreeSet<String>> {
    let mut traded: BTreeMap<String, BTreeSet<String>> = aliases
        .iter()
        .map(|a| (a.clone(), BTreeSet::new()))
        .collect();
    for record in records.values() {
        // As galata-markets keeps a record: the account's venue and alias,
        // each a field of its own.
        if record["venue"].as_str() != Some(VENUE) {
            continue;
        }
        let Some(alias) = record["alias"].as_str() else {
            continue;
        };
        let Some(currencies) = traded.get_mut(alias) else {
            continue;
        };
        for entry in record["scope"].as_array().into_iter().flatten() {
            if entry["venue"].as_str() != Some(VENUE) {
                continue;
            }
            let currency = match (entry["chain"].as_str(), entry["ticker"].as_str()) {
                (Some(chain), _) if !chain.is_empty() => chain,
                (_, Some(ticker)) if !ticker.is_empty() => currency_of(ticker),
                _ => continue,
            };
            currencies.insert(currency.to_string());
        }
    }
    traded
}

/// **One currency's MMP on one subaccount**, as the venue states it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mmp {
    /// A limit is set, and not frozen.
    Set,
    /// Frozen: its MMP orders were cancelled, and new ones wait for the
    /// owner's reset.
    Frozen,
    /// No limit is set.
    Unset,
}

/// Why a currency is not traded. **Never carries a subaccount id or a
/// figure.**
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MmpRefusal {
    /// The venue did not answer.
    #[error("{0}; galata-exec does not trade what it could not check")]
    Unasked(VenueError),
    /// No limit set for a currency the subaccount trades.
    #[error(
        "`{alias}` trades {currency} and the venue states no MMP limit for it there: the owner \
         sets one before galata-exec trades it"
    )]
    Unset {
        /// The subaccount's alias.
        alias: String,
        /// The currency.
        currency: String,
    },
    /// The start's check: every traded currency with no limit set, by
    /// alias.
    #[error(
        "the venue states no MMP limit for {}: the owner sets one for each before galata-exec \
         starts",
        .0.iter().map(|(a, c)| format!("{c} on `{a}`")).collect::<Vec<_>>().join(", ")
    )]
    NotSet(Vec<(String, String)>),
    /// Frozen by MMP.
    #[error(
        "{currency} is frozen by MMP on `{alias}`: no new {currency} order goes until the owner \
         resets it"
    )]
    Frozen {
        /// The subaccount's alias.
        alias: String,
        /// The currency.
        currency: String,
    },
}

/// Each subaccount's traded currencies' MMP, by alias, then currency.
pub type MmpStates = BTreeMap<String, BTreeMap<String, Mmp>>;

/// A positive figure, as the venue writes it.
fn positive(v: &Value) -> bool {
    let text = match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        _ => return false,
    };
    Decimal::from_str(&text).is_ok_and(|d| d > Decimal::ZERO)
}

/// **Read the MMP of each traded currency** on each declared subaccount.
pub async fn read_mmp<V: DeriveVenue>(
    venue: &V,
    subaccounts: &Subaccounts,
    traded: &BTreeMap<String, BTreeSet<String>>,
) -> Result<MmpStates, VenueError> {
    let mut states = MmpStates::new();
    for (alias, id) in &subaccounts.0 {
        let currencies = traded.get(alias).cloned().unwrap_or_default();
        let answer = venue
            .private("private/get_mmp_config", json!({ "subaccount_id": id }))
            .await?;
        let rows = answer.as_array().cloned().unwrap_or_default();
        let mut of = BTreeMap::new();
        for currency in currencies {
            let row = rows
                .iter()
                .find(|r| r["currency"].as_str() == Some(currency.as_str()));
            let state = match row {
                Some(r) if r["is_frozen"].as_bool() == Some(true) => Mmp::Frozen,
                // A limit counts only over an interval.
                Some(r)
                    if positive(&r["mmp_interval"])
                        && (positive(&r["mmp_amount_limit"])
                            || positive(&r["mmp_delta_limit"])) =>
                {
                    Mmp::Set
                }
                _ => Mmp::Unset,
            };
            of.insert(currency, state);
        }
        states.insert(alias.clone(), of);
    }
    Ok(states)
}

/// **The start's check**: every traded currency on every subaccount has a
/// limit set, or every one that has not is named. A frozen one starts, and
/// its orders wait ([`MmpGate`]).
pub async fn check_mmp<V: DeriveVenue>(
    venue: &V,
    subaccounts: &Subaccounts,
    traded: &BTreeMap<String, BTreeSet<String>>,
) -> Result<MmpStates, MmpRefusal> {
    let states = read_mmp(venue, subaccounts, traded)
        .await
        .map_err(MmpRefusal::Unasked)?;
    let unset: Vec<(String, String)> = states
        .iter()
        .flat_map(|(alias, of)| {
            of.iter()
                .filter(|(_, m)| **m == Mmp::Unset)
                .map(move |(c, _)| (alias.clone(), c.clone()))
        })
        .collect();
    if unset.is_empty() {
        Ok(states)
    } else {
        Err(MmpRefusal::NotSet(unset))
    }
}

/// **What the last read of MMP found**, for the order path: a new order goes
/// only in a currency set and not frozen; a cancel never asks.
#[derive(Debug, Default)]
pub struct MmpGate {
    state: Mutex<GateState>,
}

#[derive(Debug, Default)]
struct GateState {
    states: MmpStates,
    unasked: Option<VenueError>,
}

impl MmpGate {
    /// A gate the start's check passed.
    pub fn passed(states: MmpStates) -> MmpGate {
        MmpGate {
            state: Mutex::new(GateState {
                states,
                unasked: None,
            }),
        }
    }

    /// Take a read. One the venue did not answer keeps the last states, and
    /// is kept to be reported.
    pub fn record(&self, read: Result<MmpStates, VenueError>) {
        let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        match read {
            Ok(states) => {
                *state = GateState {
                    states,
                    unasked: None,
                }
            }
            Err(why) => state.unasked = Some(why),
        }
    }

    /// Whether a new order for `instrument` may go on `alias`: refused,
    /// naming the currency, while it is frozen, unset or never read.
    pub fn new_order(&self, alias: &str, instrument: &str) -> Result<(), MmpRefusal> {
        let currency = currency_of(instrument);
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        let refusal = |frozen: bool| {
            let (alias, currency) = (alias.to_string(), currency.to_string());
            if frozen {
                MmpRefusal::Frozen { alias, currency }
            } else {
                MmpRefusal::Unset { alias, currency }
            }
        };
        match state.states.get(alias).and_then(|of| of.get(currency)) {
            Some(Mmp::Set) => Ok(()),
            Some(Mmp::Frozen) => Err(refusal(true)),
            Some(Mmp::Unset) | None => Err(refusal(false)),
        }
    }

    /// Each traded currency's MMP by alias, and the last read the venue did
    /// not answer, for the status.
    pub fn report(&self) -> (MmpStates, Option<VenueError>) {
        let state = self.state.lock().unwrap_or_else(|p| p.into_inner());
        (state.states.clone(), state.unasked.clone())
    }
}

/// **Read MMP again every `every`** into `gate`, for the currencies `traded`
/// names as the records then stand, until `stop` resolves. It only reads:
/// nothing here sets or resets MMP.
pub async fn watch_mmp<V: DeriveVenue>(
    venue: &V,
    subaccounts: &Subaccounts,
    traded: impl Fn() -> BTreeMap<String, BTreeSet<String>>,
    every: std::time::Duration,
    gate: &MmpGate,
    stop: impl Future<Output = ()>,
) {
    tokio::pin!(stop);
    let mut tick = tokio::time::interval(every);
    tick.tick().await;
    loop {
        tokio::select! {
            _ = &mut stop => return,
            _ = tick.tick() => {
                gate.record(read_mmp(venue, subaccounts, &traded()).await);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::derive_standin::DeriveStandin;

    const S4: u64 = 125_903;
    const S5: u64 = 125_904;
    const BTC_CALL: &str = "BTC-20261225-120000-C";

    fn subs() -> Subaccounts {
        Subaccounts(BTreeMap::from([
            ("purse_s4".to_string(), S4),
            ("purse_s5".to_string(), S5),
        ]))
    }

    fn aliases() -> Vec<String> {
        vec!["purse_s4".into(), "purse_s5".into()]
    }

    /// purse_s4 trades BTC's chain and ETH's perpetual; purse_s5 NVDA's
    /// perpetual. A Hyperliquid record and another venue's entry count for
    /// neither.
    fn records() -> BTreeMap<String, Value> {
        BTreeMap::from([
            (
                "prime".to_string(),
                json!({"venue": "derive-xyz", "alias": "purse_s4", "scope": [
                    {"venue": "derive-xyz", "chain": "BTC", "max_days": 30},
                    {"venue": "derive-xyz", "ticker": "ETH-PERP"},
                    {"venue": "hyperliquid", "ticker": "SOL"},
                ]}),
            ),
            (
                "rwa".to_string(),
                json!({"venue": "derive-xyz", "alias": "purse_s5", "scope": [
                    {"venue": "derive-xyz", "ticker": "NVDA-PERP"},
                ]}),
            ),
            (
                "elsewhere".to_string(),
                json!({"venue": "hyperliquid", "alias": "purse_s4", "scope": [
                    {"venue": "derive-xyz", "ticker": "HYPE-PERP"},
                ]}),
            ),
        ])
    }

    fn set(v: &DeriveStandin) {
        v.with(|s| {
            s.set_mmp(S4, "BTC", false);
            s.set_mmp(S4, "ETH", false);
            s.set_mmp(S5, "NVDA", false);
        });
    }

    #[test]
    fn each_subaccount_trades_the_currencies_its_records_scope() {
        let traded = traded_currencies(&records(), &aliases());
        let of = |a: &str| traded[a].iter().cloned().collect::<Vec<_>>();
        assert_eq!(of("purse_s4"), ["BTC", "ETH"]);
        assert_eq!(of("purse_s5"), ["NVDA"]);
        assert_eq!(currency_of(BTC_CALL), "BTC");
        assert_eq!(currency_of("ETH-PERP"), "ETH");
    }

    /// derive-execution, "No MMP limit for a currency".
    #[tokio::test]
    async fn a_traded_currency_without_an_mmp_limit_stops_the_start() {
        let v = DeriveStandin::default();
        set(&v);
        let traded = traded_currencies(&records(), &aliases());
        check_mmp(&v, &subs(), &traded).await.unwrap();

        v.with(|s| s.mmp.get_mut(&S5).unwrap().clear());
        let e = check_mmp(&v, &subs(), &traded).await.unwrap_err();
        assert_eq!(
            e,
            MmpRefusal::NotSet(vec![("purse_s5".into(), "NVDA".into())])
        );
        let why = e.to_string();
        assert!(why.contains("NVDA on `purse_s5`"), "{why}");
        assert!(!why.contains(&S5.to_string()), "{why}");
        // Every one missing is named at once.
        v.with(|s| {
            s.mmp
                .get_mut(&S4)
                .unwrap()
                .retain(|r| r["currency"] != "BTC")
        });
        let why = check_mmp(&v, &subs(), &traded)
            .await
            .unwrap_err()
            .to_string();
        assert!(
            why.contains("BTC on `purse_s4`, NVDA on `purse_s5`"),
            "{why}"
        );
        set(&v);
        v.with(|s| s.mmp.get_mut(&S5).unwrap().clear());

        // A row whose limits are both zero, or with no interval, sets none.
        v.with(|s| {
            s.set_mmp(S5, "NVDA", false);
            s.mmp.get_mut(&S5).unwrap()[0]["mmp_interval"] = json!(0);
        });
        assert!(matches!(
            check_mmp(&v, &subs(), &traded).await,
            Err(MmpRefusal::NotSet(_))
        ));
        v.with(|s| {
            s.set_mmp(S5, "NVDA", false);
            let row = &mut s.mmp.get_mut(&S5).unwrap()[0];
            row["mmp_amount_limit"] = json!("0");
            row["mmp_delta_limit"] = json!("0");
        });
        assert!(matches!(
            check_mmp(&v, &subs(), &traded).await,
            Err(MmpRefusal::NotSet(_))
        ));
        v.with(|s| s.unanswered = true);
        assert!(matches!(
            check_mmp(&v, &subs(), &traded).await,
            Err(MmpRefusal::Unasked(_))
        ));
    }

    /// derive-execution, "MMP trips": no new BTC order on purse_s4, the
    /// freeze stated, and never reset.
    #[tokio::test(start_paused = true)]
    async fn a_frozen_currency_stops_its_new_orders_and_is_never_reset() {
        let v = DeriveStandin::default();
        set(&v);
        let traded = traded_currencies(&records(), &aliases());
        let gate = MmpGate::passed(check_mmp(&v, &subs(), &traded).await.unwrap());
        assert!(gate.new_order("purse_s4", BTC_CALL).is_ok());

        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let every = std::time::Duration::from_secs(60);
        let declared = subs();
        let watch = watch_mmp(&v, &declared, || traded.clone(), every, &gate, async {
            let _ = stopped.await;
        });
        let tripped = async {
            v.with(|s| s.set_mmp(S4, "BTC", true));
            tokio::time::sleep(every * 3 + std::time::Duration::from_secs(1)).await;
            let _ = stop.send(());
        };
        tokio::join!(watch, tripped);

        let e = gate.new_order("purse_s4", BTC_CALL).unwrap_err();
        assert_eq!(
            e,
            MmpRefusal::Frozen {
                alias: "purse_s4".into(),
                currency: "BTC".into()
            }
        );
        assert!(gate.new_order("purse_s4", "BTC-PERP").is_err());
        assert!(gate.new_order("purse_s4", "ETH-PERP").is_ok());
        assert!(gate.new_order("purse_s5", "NVDA-PERP").is_ok());
        // A currency no record scoped was never read: not traded.
        assert!(matches!(
            gate.new_order("purse_s4", "SOL-PERP"),
            Err(MmpRefusal::Unset { .. })
        ));
        assert_eq!(gate.report().0["purse_s4"]["BTC"], Mmp::Frozen);
        // Read every minute, and nothing but reads: still frozen at the venue.
        let asked = v.with(|s| s.asked.clone());
        assert!(
            asked.len() >= 4 && asked.iter().all(|m| *m == "private/get_mmp_config"),
            "{asked:?}"
        );
        assert_eq!(v.with(|s| s.mmp[&S4].clone())[1]["is_frozen"], true);
    }

    #[test]
    fn an_unanswered_read_keeps_the_last_states() {
        let gate = MmpGate::passed(BTreeMap::from([(
            "purse_s4".to_string(),
            BTreeMap::from([("ETH".to_string(), Mmp::Set)]),
        )]));
        gate.record(Err(VenueError {
            what: "private/get_mmp_config".into(),
            why: "timed out".into(),
        }));
        assert!(gate.new_order("purse_s4", "ETH-PERP").is_ok());
        assert!(gate.report().1.is_some());
    }

    /// **galata-exec never changes MMP or turns on cancel-on-disconnect**: no
    /// source of its library names the requests that would.
    #[test]
    fn no_source_names_a_request_that_changes_mmp_or_turns_on_the_disconnect_cancel() {
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let forbidden = [
            concat!("reset", "_mmp"),
            concat!("set_mmp", "_config"),
            concat!("cancel_on", "_disconnect"),
        ];
        let mut read = 0;
        for entry in std::fs::read_dir(&src).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                read += 1;
                for f in forbidden {
                    assert!(!text.contains(f), "{} names {f}", path.display());
                }
            }
        }
        assert!(read > 5);
    }
}
