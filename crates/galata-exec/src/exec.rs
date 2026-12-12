//! **One venue's execution** (`execution-gateway`, tasks 6.5 to 6.8): each
//! command from the order stream turned into one signed request on its
//! account, once; the start cancel; the venue deadline when the venue
//! allows it; the halts; the daily action cap of a unified account; and the
//! report the guard and the health judge read.
//!
//! **Two kinds of account** (`add-exec-shared-accounts`). On an **algo
//! account** galata-exec owns every order: it cancels them all at start and
//! on a halt, and asks the venue for a cancel deadline. A **shared account**
//! is one the owner also trades by hand: there it cancels only the orders
//! whose client id bears a galata mark, asks for no deadline, and takes a
//! granted client's orders and no algo's.
//!
//! Every request names its sub-account ([`Signer::request`]), except one for
//! the master where the configuration declares it shared
//! ([`Signer::request_master`]). Nothing here can move funds, or name an
//! address in what it reports.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use galata_wire::Side;
use galata_wire::algo_id::AlgoId;
use galata_wire::client_id::{self, Placed};
use galata_wire::exec::{Command, Message, SCHEMA, TimeInForce, checks};
use galata_wire::shared::Shared;
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Value, json};

use crate::accounts::{Resolved, Wallet};
use crate::sign::{
    Action, Address, CancelByCloid, CancelOne, Grouping, Modify, Oid, OrderKind, OrderWire,
};
use crate::venue::{Signer, Venue, now_ms, signing_of};

/// The actions a unified (or portfolio-margin) account may take in a day
/// (`design/measured.md`, 2026-12-02).
pub const UNIFIED_DAILY_ACTIONS: u64 = 50_000;

/// How far ahead the venue deadline is set, and how often renewed.
pub const DEADLINE_AHEAD_MS: u64 = 60_000;

/// What became of one command.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "outcome", content = "detail", rename_all = "snake_case")]
pub enum Outcome {
    /// Sent, and the venue accepted it: its own word for what happened.
    Sent(String),
    /// Already executed: nothing sent.
    Repeat,
    /// Refused here, before anything was signed.
    Refused(String),
    /// Sent, and the venue refused it, in its own words.
    VenueRefused(String),
    /// Sent, and no answer could be read.
    Failed(String),
}

/// What the report says in place of a refusal's reason.
pub const REASON_ELSEWHERE: &str = "the reason is on the strategy window's refusals";

impl Outcome {
    /// **The outcome as the report states it.** A refusal's reason may name
    /// what an order is worth or a limit's value, and the report holds no
    /// cash amount (`execution-gateway`, "galata-exec reports its state"):
    /// the reason is on the strategy window's refusals and in the log.
    pub fn stated(&self) -> Outcome {
        match self {
            Outcome::Refused(_) => Outcome::Refused(REASON_ELSEWHERE.into()),
            Outcome::VenueRefused(_) => Outcome::VenueRefused(REASON_ELSEWHERE.into()),
            other => other.clone(),
        }
    }
}

/// **A venue's instruments**: asset number and size decimals, by the coin
/// name the venue uses (`BTC`, `xyz:XYZ100`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Assets(pub BTreeMap<String, (u32, u32)>);

/// **Every open order on `sub`, on every dex `assets` lists.** Hyperliquid
/// answers `openOrders` for the main dex alone unless asked for another by
/// name, so each is asked: on 2026-12-03 every cancel, the halt's included,
/// missed an algo's `xyz` orders, which rested until cancelled by hand.
pub async fn open_orders<V: Venue>(
    venue: &V,
    sub: crate::sign::Address,
    assets: &Assets,
) -> Result<Vec<Value>, String> {
    let mut all = Vec::new();
    for dex in assets.dexes() {
        let mut ask = json!({"type": "openOrders", "user": sub.text()});
        if !dex.is_empty() {
            ask["dex"] = json!(dex);
        }
        let open = venue.info(ask).await.map_err(|e| e.to_string())?;
        all.extend(open.as_array().into_iter().flatten().cloned());
    }
    Ok(all)
}

impl Assets {
    /// **Every dex it lists**: the main one (`""`), then each named one, as
    /// its coins name them (`xyz:XYZ100`).
    pub fn dexes(&self) -> Vec<String> {
        let named: BTreeSet<String> = self
            .0
            .keys()
            .filter_map(|coin| coin.split_once(':').map(|(dex, _)| dex.to_string()))
            .collect();
        std::iter::once(String::new()).chain(named).collect()
    }

    /// Read the main dex and each named dex.
    pub async fn load<V: Venue>(venue: &V, dexes: &[String]) -> Result<Assets, String> {
        let mut out = BTreeMap::new();
        let main = venue
            .info(json!({"type": "meta"}))
            .await
            .map_err(|e| e.to_string())?;
        for (i, a) in main["universe"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            if let (Some(name), Some(d)) = (a["name"].as_str(), a["szDecimals"].as_u64()) {
                out.insert(name.to_string(), (i as u32, d as u32));
            }
        }
        if !dexes.is_empty() {
            let listed = venue
                .info(json!({"type": "perpDexs"}))
                .await
                .map_err(|e| e.to_string())?;
            for dex in dexes {
                let index = listed
                    .as_array()
                    .into_iter()
                    .flatten()
                    .position(|d| d["name"].as_str() == Some(dex.as_str()))
                    .ok_or_else(|| format!("the venue lists no dex {dex}"))?;
                let meta = venue
                    .info(json!({"type": "meta", "dex": dex}))
                    .await
                    .map_err(|e| e.to_string())?;
                for (i, a) in meta["universe"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .enumerate()
                {
                    if let (Some(name), Some(d)) = (a["name"].as_str(), a["szDecimals"].as_u64()) {
                        let number = 100_000 + index as u32 * 10_000 + i as u32;
                        out.insert(name.to_string(), (number, d as u32));
                    }
                }
            }
        }
        Ok(Assets(out))
    }

    /// The venue's coin name for galata's ticker on a dex.
    pub fn coin(ticker: &str, dex: Option<&str>) -> String {
        match dex {
            Some(dex) if !dex.is_empty() && !ticker.contains(':') => format!("{dex}:{ticker}"),
            _ => ticker.to_string(),
        }
    }

    /// A coin's asset number and size decimals.
    pub fn of(&self, coin: &str) -> Option<(u32, u32)> {
        self.0.get(coin).copied()
    }
}

/// A number as the venue takes it: no trailing zeros.
fn wire(n: Decimal) -> String {
    n.normalize().to_string()
}

/// **Whether galata-exec owns every order on an account.**
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountKind {
    /// An algo account: every order on it is galata-exec's.
    #[default]
    Algo,
    /// A shared account: the owner also trades it by hand.
    Shared,
}

/// Why no venue deadline is asked for on a shared account.
pub const NO_DEADLINE_ON_SHARED: &str =
    "a shared account: the venue's deadline would cancel the orders placed by hand";

/// **Whose an open order is, by its client id**: galata's where it bears an
/// algo's mark with one of `algo_numbers`, or a client's mark with a number
/// galata gave a client. What the start cancel, the guard and a halt cancel
/// on a shared account, and all they cancel there.
pub fn galatas(algo_numbers: BTreeSet<u16>) -> impl Fn(Option<&str>) -> bool {
    move |cloid| {
        Placed::of(cloid).is_galatas(
            |n| algo_numbers.contains(&n),
            |n| client_id::name_of(n).is_some(),
        )
    }
}

/// **What galata-exec states of one account** in its report: no size,
/// price, cash amount or address.
///
/// `hand` and `adoptions` are left out while empty, so a reader from before
/// them reads the report as it always did.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct AccountReport {
    /// Whether it is an algo account or a shared one.
    pub kind: AccountKind,
    /// Why no venue deadline is asked for, where none is: a shared account.
    pub deadline_unused: Option<String>,
    /// Whether it is halted.
    pub halted: bool,
    /// Who halted it, while it is.
    pub halted_by: Option<String>,
    /// When, in micros, while it is.
    pub halted_at_micros: Option<i64>,
    /// The venue deadline, while set: when it falls due.
    pub deadline_until_ms: Option<u64>,
    /// The venue's reason for refusing the deadline, while it refuses.
    pub deadline_refused: Option<String>,
    /// The account's mode, as the venue states it.
    pub mode: Option<String>,
    /// Actions sent today (UTC).
    pub actions_today: u64,
    /// The venue's daily cap, where it has one.
    pub daily_cap: Option<u64>,
    /// Whether the start cancel found nothing left open.
    pub started_clean: bool,
    /// Whether the strategy window was rebuilt since the start.
    pub window_rebuilt: bool,
    /// Why it could not be, while it cannot.
    pub window_unbuilt: Option<String>,
    /// Coins whose strategies do not sum to the venue's position.
    pub mismatched: Vec<String>,
    /// Coins no algo's fills were seen on, with when.
    pub no_algo_fills: BTreeMap<String, u64>,
    /// When the account window last delivered.
    pub account_frame_ms: Option<u64>,
    /// Coins in which the hand holds a position on an algo account: what
    /// the venue holds beyond the strategies'
    /// (`adopt-hand-positions-on-algo-accounts`). Never its size.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hand: Vec<String>,
    /// Each adoption since the start: a coin whose difference no fill
    /// stated, taken as the hand's, and when.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub adoptions: Vec<Adopted>,
    /// **Each resync since the start** (`resync-algo-to-venue`): an algo's
    /// position in a coin it alone trades, brought to the venue's by a fill
    /// no algo placed or by an adoption, and when. Never a size or a price.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub resyncs: Vec<Resynced>,
    /// Coins holding a fill whose owner the venue has not stated yet, each
    /// with its oldest such fill's time, in ms
    /// (`reattribute-unanswered-algo-fills`). Never a size. Left out while
    /// empty, as `hand` is.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub undetermined: BTreeMap<String, u64>,
    /// **Derive's alone** (`add-derive-algo-execution`): the risk universe
    /// the subaccount trades, by the venue's name. Left out elsewhere.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub universe: Option<String>,
    /// Derive's alone: each traded currency's MMP, `set`, `frozen` or
    /// `unset`, as the venue last stated it.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub mmp: BTreeMap<String, String>,
    /// Derive's alone: the last algo order on the subaccount that lapsed,
    /// its renewal refused or late. Never its size or price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_lapse: Option<Lapsed>,
}

/// **An algo order that lapsed**, as the report states it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Lapsed {
    /// Its client id, the venue's label.
    pub label: String,
    /// Its instrument.
    pub instrument: String,
    /// When galata-exec learnt it was gone, ms.
    pub at_ms: u64,
    /// Why it was not renewed: the venue's refusal, or that it waited too
    /// long. `None` where none was asked of it in time.
    pub why: Option<String>,
}

/// One adoption, as the report states it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Adopted {
    /// The coin.
    pub coin: String,
    /// When, in ms.
    pub at_ms: u64,
}

/// One resync, as the report states it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Resynced {
    /// The algo, by its record's name; its strategy where no record names it.
    pub algo: String,
    /// The coin.
    pub coin: String,
    /// When, in ms.
    pub at_ms: u64,
    /// What made it: `fill` or `adoption`.
    pub by: String,
}

/// **galata-exec's report**, rewritten at each change and each heartbeat.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Report {
    /// The venue.
    pub venue: String,
    /// Each account it trades, by alias.
    pub accounts: BTreeMap<String, AccountReport>,
    /// Its API wallet's expiry.
    pub wallet_valid_until_ms: Option<u64>,
    /// Whole days left before it.
    pub wallet_days_left: Option<u64>,
    /// Whether fewer than the declared days remain.
    pub wallet_warn: bool,
    /// The last command's message id and outcome.
    pub last_command: Option<(String, Outcome)>,
    /// The last failure, with its time.
    pub last_failure: Option<(u64, String)>,
    /// When galata-exec last said it was alive: what the guard reads.
    pub heartbeat_ms: u64,
    /// **Derive's alone**: when the session key expires, ms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_expiry_ms: Option<u64>,
    /// Derive's alone: whole days before the key expires.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_days_left: Option<u64>,
    /// Derive's alone: whether fewer than the declared days remain.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub key_warn: bool,
    /// Derive's alone: why the key's last check failed; new orders are
    /// refused while it stands. Names scopes or aliases, never a key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_refused: Option<String>,
    /// Derive's alone: the declared order lifetime, seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_lifetime_secs: Option<u64>,
    /// Why galata-exec refused to start, where it did: written as it stops.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_refused: Option<String>,
}

/// What galata-exec holds of one account for the checks.
#[derive(Debug, Clone, Default)]
pub struct Book {
    /// Each strategy's positions.
    pub positions: BTreeMap<String, Vec<galata_wire::exec::window::StrategyPosition>>,
    /// Every strategy's open orders; on a shared account, each client's, by
    /// its window name.
    pub open_orders: BTreeMap<String, Vec<galata_wire::exec::window::OpenOrder>>,
    /// Why the ledger's history cannot be trusted, where it cannot.
    pub untrusted: Option<String>,
    /// **A shared account's own position in each coin**, signed: what it held
    /// when galata-exec started, and every fill since, whoever placed it.
    /// What a client's order is checked against. Empty on an algo account.
    pub account: BTreeMap<String, Decimal>,
}

/// **A check a command must pass before it is signed** (`algo-pretrade-checks`):
/// `Err` with the reason refuses it.
pub type Gate = Box<dyn Fn(&Message) -> Result<(), String> + Send + Sync>;

/// **What a command is admitted against before any venue's module signs
/// it** (`execution-gateway`, `algo-pretrade-checks`): the same on every
/// venue, so Hyperliquid's executor and Derive's ask the same questions in
/// the same order.
pub trait Admits {
    /// The accounts it trades, by alias.
    fn declared(&self) -> Vec<String>;
    /// The shared accounts and their clients.
    fn shared_accounts(&self) -> &Shared;
    /// Whether `alias` is halted.
    fn is_halted(&self, alias: &str) -> bool;
    /// Why `alias` may send no new order today, where it may not.
    fn capped_now(&self, alias: &str) -> Option<String>;
    /// The view an algo's command is checked against.
    fn algo_view(&self, alias: &str, strategy: &str) -> checks::View;
    /// The view a client's command is checked against.
    fn shared_view(&self, alias: &str, client: &str) -> checks::ClientView;
    /// A strategy's limits, as the records state them.
    fn algo_limits(&self, strategy: &str) -> Option<&checks::AlgoLimits>;
    /// The checks every placement and amendment passes, where set.
    fn gate_of(&self) -> Option<&Gate>;
}

/// A client's command on a shared account: the client's name and number.
pub type ClientOf = Option<(String, u16)>;

/// How much later than a cancel-all was received the next one must have
/// begun for the earlier to count as done by it: more than any difference
/// between galata-markets' clock and galata-exec's.
pub const CANCEL_ALL_MARGIN_MS: u64 = 1_000;

/// How old a placement or an amendment may be, from when galata-markets
/// received it, and still be sent (`execution-gateway`, "A command that
/// waited too long adds no order"). Past this the sender has stopped waiting
/// for it: an algo treats an order unacknowledged that long as stuck, and a
/// person has read the outcome as unknown.
pub const COMMAND_STALE: std::time::Duration = std::time::Duration::from_secs(30);

/// **Refuse a command that waited too long to add an order**, unsigned. A
/// queue that built up while galata-exec was down, or behind a slow venue,
/// is then worked off without placing what nobody is waiting for any more.
/// A cancel is never too old: dropping one could leave an order resting.
pub fn too_old(m: &Message, now_micros: i64) -> Option<Outcome> {
    if !m.command.adds() {
        return None;
    }
    let waited = now_micros.saturating_sub(m.received_micros);
    let limit = i64::try_from(COMMAND_STALE.as_micros()).unwrap_or(i64::MAX);
    (waited > limit).then(|| {
        Outcome::Refused(format!(
            "it waited {} s to be sent, past the {} s after which an order is not added",
            waited / 1_000_000,
            COMMAND_STALE.as_secs()
        ))
    })
}

/// **A command an algo account received before this start is not executed**
/// (`execution-gateway`, "Nothing from before a start is sent"). The start
/// cancel removed every order on the account, so a cancel from before it has
/// nothing left to cancel and is a repeat, asking the venue nothing; a
/// placement or an amendment from before it is refused unsigned. Both, or
/// neither: an order is never placed whose cancel was passed over, because a
/// cancel is received after its placement. A shared account's are executed
/// as ever: its start cancel leaves the owner's orders, and a client's
/// cancel may be of one of those it placed.
///
/// Until 2026-12-12 a queue left by a run that fell behind was executed
/// command by command at the next start, a venue request for each cancel:
/// hours of it, with an enabled algo's fresh orders waiting behind.
pub fn before_start(m: &Message, started_micros: i64, shared: bool) -> Option<Outcome> {
    if shared || m.received_micros >= started_micros {
        return None;
    }
    Some(if m.command.adds() {
        Outcome::Refused(
            "it was received before galata-exec started: the start cancelled every order \
             on the account, and nothing from before it is sent"
                .into(),
        )
    } else {
        Outcome::Repeat
    })
}

/// **Admit one command, or refuse it unsigned**: its schema, its account,
/// the account's kind, and for one that adds an order the halt, the day's
/// cap, the same checks galata-markets made, and the gate.
pub fn admit(a: &impl Admits, m: &Message) -> Result<ClientOf, Outcome> {
    if m.schema != SCHEMA {
        return Err(Outcome::Refused(format!(
            "schema {} is not {SCHEMA}",
            m.schema
        )));
    }
    let alias = m.alias.as_str();
    let declared = a.declared();
    if !declared.iter().any(|d| d == alias) {
        return Err(Outcome::Refused(format!(
            "`{alias}` is not an execution account: galata-exec trades {declared:?} alone"
        )));
    }
    // An account takes an algo's orders or a client's, by its kind
    // (`shared-account-orders`): what reached the stream for the other
    // kind is not signed.
    let client = match (&m.client, a.shared_accounts().is_shared(alias)) {
        (Some(_), false) => {
            return Err(Outcome::Refused(format!(
                "`{alias}` is not a shared account: a client's order is taken on a \
                 shared account alone"
            )));
        }
        (None, true) => {
            return Err(Outcome::Refused(format!(
                "`{alias}` is a shared account: it takes a granted client's orders, and \
                 no algo's"
            )));
        }
        (Some(client), true) => {
            let Some(rules) = a.shared_accounts().rules(client, alias) else {
                return Err(Outcome::Refused(format!(
                    "the configuration names `{client}` for no order on {alias}"
                )));
            };
            Some((client.as_str(), rules.number, rules.limits))
        }
        (None, false) => None,
    };
    if let Some((client, number, limits)) = client {
        // The order is the client's own: its id bears the client's mark
        // and number, so it is none placed by hand and no other client's.
        if let Some(cloid) = m.command.cloid()
            && !matches!(Placed::of(Some(cloid)), Placed::Client(id) if id.number == number)
        {
            return Err(Outcome::Refused(format!(
                "{cloid} is not a client order of {client}'s"
            )));
        }
        if m.command.adds() {
            if a.is_halted(alias) {
                return Err(Outcome::Refused(format!(
                    "{alias} is halted: cancels alone are sent"
                )));
            }
            if let Some(why) = a.capped_now(alias) {
                return Err(Outcome::Refused(why));
            }
            // The same checks galata-markets made, against galata-exec's
            // own state and the same configuration.
            let view = a.shared_view(alias, client);
            if let Err(why) = checks::check_client(&m.command, &limits, &view) {
                return Err(Outcome::Refused(why));
            }
        }
    } else if m.command.adds() {
        if a.is_halted(alias) {
            return Err(Outcome::Refused(format!(
                "{alias} is halted: cancels alone are sent"
            )));
        }
        if let Some(why) = a.capped_now(alias) {
            return Err(Outcome::Refused(why));
        }
        // The same checks galata-markets made, against galata-exec's own
        // state: what reached the stream by mistake is still not signed
        // (`algo-pretrade-checks`).
        let view = a.algo_view(alias, &m.strategy);
        if let Err(why) =
            checks::check_algo(&m.command, &m.strategy, a.algo_limits(&m.strategy), &view)
        {
            return Err(Outcome::Refused(why));
        }
        if let Some(gate) = a.gate_of()
            && let Err(why) = gate(m)
        {
            return Err(Outcome::Refused(why));
        }
    }
    Ok(client.map(|(client, number, _)| (client.to_string(), number)))
}

/// **One venue's executor.**
pub struct Exec<V: Venue> {
    venue: V,
    signer: Signer,
    accounts: Resolved,
    assets: Assets,
    /// The client ids placed in this run, and found placed in an earlier one.
    executed: HashSet<String>,
    /// When each strategy's last cancel-all found nothing left open, by
    /// `(alias, strategy)`, in ms: forgotten once anything is sent for it
    /// that could leave an order open.
    cancelled_all: BTreeMap<(String, String), u64>,
    halted: BTreeSet<String>,
    /// Each strategy's algo number, from the algo records.
    numbers: BTreeMap<String, u16>,
    /// Each strategy's algo name, for the report.
    names: BTreeMap<String, String>,
    /// Each strategy's limits with its classes' figures, from the algo
    /// records (`add-algo-params`).
    limits: BTreeMap<String, checks::AlgoLimits>,
    /// By account: each strategy's positions, every strategy's open orders,
    /// and why the ledger's history of it cannot be trusted.
    books: BTreeMap<String, Book>,
    cap_share: f64,
    day: u64,
    gate: Option<Gate>,
    /// The shared accounts and their clients; none unless set.
    shared: Shared,
    /// The master's alias, where it is declared shared: the one account
    /// signed for with no vault.
    master: Option<String>,
    /// The venue's order id of each order placed since last asked, with its
    /// client id: what tells a later fill whose it is.
    learned: Vec<(String, String)>,
    /// What it reports.
    pub report: Report,
}

impl<V: Venue> Exec<V> {
    /// An executor of `accounts` on `venue`, signing with `signer`.
    pub fn new(
        venue_name: &str,
        venue: V,
        signer: Signer,
        accounts: Resolved,
        assets: Assets,
        cap_share: f64,
    ) -> Exec<V> {
        let report = Report {
            venue: venue_name.to_string(),
            accounts: accounts
                .0
                .keys()
                .map(|a| (a.clone(), AccountReport::default()))
                .collect(),
            ..Report::default()
        };
        Exec {
            venue,
            signer,
            accounts,
            assets,
            executed: HashSet::new(),
            cancelled_all: BTreeMap::new(),
            halted: BTreeSet::new(),
            numbers: BTreeMap::new(),
            names: BTreeMap::new(),
            limits: BTreeMap::new(),
            books: BTreeMap::new(),
            cap_share,
            day: now_ms() / 86_400_000,
            gate: None,
            shared: Shared::default(),
            master: None,
            learned: Vec::new(),
            report,
        }
    }

    /// The venue's instruments, as read at start.
    pub fn assets(&self) -> &Assets {
        &self.assets
    }

    /// The clients the configuration names for the shared account `alias`.
    pub fn clients_of(&self, alias: &str) -> Vec<String> {
        self.shared
            .clients
            .iter()
            .filter(|(_, rules)| rules.accounts.contains(alias))
            .map(|(name, _)| name.clone())
            .collect()
    }

    /// **The venue's order id of each order placed since last asked**, an
    /// algo's or a client's, with its client id. A fill names its order by
    /// the venue's id alone; this is how it is told whose without asking the
    /// venue (`reattribute-unanswered-algo-fills`).
    pub fn take_learned(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.learned)
    }

    /// **The shared accounts and their clients**, as the configuration
    /// declares them, and the master's alias where the master is one of
    /// them. Until this is called every account is an algo account, and no
    /// request can be signed for the master.
    pub fn set_shared(&mut self, shared: Shared, master: Option<&str>) {
        self.master = master.filter(|m| shared.is_shared(m)).map(str::to_string);
        for (alias, account) in &mut self.report.accounts {
            if shared.is_shared(alias) {
                account.kind = AccountKind::Shared;
                account.deadline_unused = Some(NO_DEADLINE_ON_SHARED.into());
            }
        }
        self.shared = shared;
    }

    /// Whether `alias` is a shared account.
    pub fn is_shared(&self, alias: &str) -> bool {
        self.shared.is_shared(alias)
    }

    /// Whose an open order is, as the records now stand ([`galatas`]).
    fn galatas(&self) -> impl Fn(Option<&str>) -> bool + use<V> {
        galatas(self.numbers.values().copied().collect())
    }

    /// **The view a client's command on the shared account `alias` is
    /// checked against**: the account's own position, the client's resting
    /// orders, and what stops new orders.
    pub fn client_view(&self, alias: &str, client: &str) -> checks::ClientView {
        let book = self.books.get(alias);
        let account = self.report.accounts.get(alias);
        checks::ClientView {
            positions: book.map(|b| b.account.clone()).unwrap_or_default(),
            open_orders: book
                .and_then(|b| b.open_orders.get(&client_id::window_name(client)).cloned())
                .unwrap_or_default(),
            mismatched: account.map(|a| a.mismatched.clone()).unwrap_or_default(),
            baseline: account.is_some_and(|a| a.window_rebuilt),
            untrusted: book.and_then(|b| b.untrusted.clone()),
            halted: self.halted.contains(alias),
            // galata-exec is the one running this.
            exec_stale: false,
        }
    }

    /// The checks every placement and amendment passes before signing.
    pub fn set_gate(&mut self, gate: Gate) {
        self.gate = Some(gate);
    }

    /// Each strategy's algo number, as the records now state them.
    pub fn set_numbers(&mut self, numbers: BTreeMap<String, u16>) {
        self.numbers = numbers;
    }

    /// Each strategy's algo name, as the records now state them.
    pub fn set_names(&mut self, names: BTreeMap<String, String>) {
        self.names = names;
    }

    /// Each strategy's limits, as the records now state them.
    pub fn set_limits(&mut self, limits: BTreeMap<String, checks::AlgoLimits>) {
        self.limits = limits;
    }

    /// What galata-exec holds of `alias` for the checks.
    pub fn book_mut(&mut self, alias: &str) -> &mut Book {
        self.books.entry(alias.to_string()).or_default()
    }

    /// **The view a command of `strategy` on `alias` is checked against.**
    pub fn view(&self, alias: &str, strategy: &str) -> checks::View {
        let book = self.books.get(alias);
        let account = self.report.accounts.get(alias);
        checks::View {
            positions: book
                .and_then(|b| b.positions.get(strategy).cloned())
                .unwrap_or_default(),
            open_orders: book.map(|b| b.open_orders.clone()).unwrap_or_default(),
            mismatched: account.map(|a| a.mismatched.clone()).unwrap_or_default(),
            rebuilt: account.is_some_and(|a| a.window_rebuilt),
            untrusted: book.and_then(|b| b.untrusted.clone()),
            // No venue galata-exec trades lists options yet, so it holds no
            // option pricing: an option command would be refused for want of
            // it, the safe way, until a venue with options fills it in.
            ..checks::View::default()
        }
    }

    /// The API wallet's standing, for the report.
    pub fn set_wallet(&mut self, wallet: &Wallet) {
        self.report.wallet_valid_until_ms = wallet.valid_until_ms;
        self.report.wallet_days_left = wallet.days_left;
        self.report.wallet_warn = wallet.warn;
    }

    /// The window's state of `alias`, for the report and the gates.
    pub fn set_window(
        &mut self,
        alias: &str,
        window: &crate::window::Window,
        unbuilt: Option<String>,
    ) {
        let a = self.account(alias);
        a.window_rebuilt = window.rebuilt;
        a.window_unbuilt = unbuilt;
        a.mismatched = window.mismatched.iter().cloned().collect();
        a.no_algo_fills = window.no_algo.clone();
        a.account_frame_ms = window.last_frame_ms;
        a.hand = window.hand().into_keys().collect();
        a.undetermined = window.undetermined();
        a.adoptions = window
            .adoptions
            .iter()
            .map(|x| Adopted {
                coin: x.coin.clone(),
                at_ms: x.at_ms,
            })
            .collect();
        let resyncs = window
            .resyncs
            .iter()
            .map(|x| Resynced {
                algo: self
                    .names
                    .get(&x.strategy)
                    .cloned()
                    .unwrap_or_else(|| x.strategy.clone()),
                coin: x.coin.clone(),
                at_ms: x.at_ms,
                by: x.by.to_string(),
            })
            .collect();
        self.account(alias).resyncs = resyncs;
    }

    /// The sub-account of `alias`, for the window's reads.
    pub fn sub_of(&self, alias: &str) -> Option<Address> {
        self.sub(alias)
    }

    /// Each strategy's algo number, as last set.
    pub fn numbers(&self) -> &BTreeMap<String, u16> {
        &self.numbers
    }

    /// Who halted `alias` and when, as the halt states it; cleared on a resume.
    pub fn halted_by(&mut self, alias: &str, by: Option<String>, at_micros: Option<i64>) {
        if self.sub(alias).is_none() {
            return;
        }
        let a = self.account(alias);
        a.halted_by = by;
        a.halted_at_micros = at_micros;
    }

    /// Say it is alive, as of now.
    pub fn beat(&mut self) {
        self.report.heartbeat_ms = now_ms();
    }

    fn sub(&self, alias: &str) -> Option<Address> {
        self.accounts.0.get(alias).copied()
    }

    fn account(&mut self, alias: &str) -> &mut AccountReport {
        self.report.accounts.entry(alias.to_string()).or_default()
    }

    fn fail(&mut self, why: String) {
        self.report.last_failure = Some((now_ms(), why));
    }

    /// **Send one action on `alias`**, counting it against the day.
    async fn send(&mut self, alias: &str, action: &Action) -> Result<Value, String> {
        let sub = self.sub(alias).ok_or("no such account")?;
        let today = now_ms() / 86_400_000;
        if today != self.day {
            self.day = today;
            for a in self.report.accounts.values_mut() {
                a.actions_today = 0;
            }
        }
        self.account(alias).actions_today += 1;
        let how = signing_of(alias, sub, self.master.as_deref());
        let body = self.signer.request_as(action, how);
        self.venue.exchange(body).await.map_err(|e| e.to_string())
    }

    /// Whether `alias` has used its share of the venue's daily cap.
    fn capped(&self, alias: &str) -> Option<String> {
        let a = self.report.accounts.get(alias)?;
        let cap = a.daily_cap?;
        let limit = (cap as f64 * self.cap_share).floor() as u64;
        (a.actions_today >= limit).then(|| {
            format!(
                "{alias} has sent {} of the {limit} actions it may send today (the venue caps it at \
                 {cap}): new orders wait until 00:00 UTC; cancels are still sent",
                a.actions_today
            )
        })
    }

    /// **Execute one command**, once. `redelivered` says the stream handed it
    /// before, so it may have been sent: the venue is asked first.
    pub async fn handle(&mut self, message: &Message, redelivered: bool) -> Outcome {
        let outcome = self.execute(message, redelivered).await;
        self.report.last_command = Some((message.message_id(), outcome.stated()));
        if let Outcome::Failed(why) = &outcome {
            self.fail(why.clone());
        }
        outcome
    }

    async fn execute(&mut self, m: &Message, redelivered: bool) -> Outcome {
        let client = match admit(self, m) {
            Ok(client) => client,
            Err(refused) => return refused,
        };
        let alias = m.alias.as_str();
        let Some(sub) = self.sub(alias) else {
            return Outcome::Refused(format!("`{alias}` is not an execution account"));
        };
        match &m.command {
            Command::Place(p) => {
                if self.executed.contains(&p.cloid) {
                    return Outcome::Repeat;
                }
                if redelivered && self.known(sub, &p.cloid).await {
                    self.executed.insert(p.cloid.clone());
                    return Outcome::Repeat;
                }
                let coin = Assets::coin(p.ticker.as_str(), p.dex.as_deref());
                let Some((asset, _)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let order = OrderWire {
                    a: asset,
                    b: p.side == Side::Bid,
                    p: wire(p.price),
                    s: wire(p.size),
                    // An algo's reduce-only is the strategy's, checked
                    // before; never the venue's, which nets every strategy
                    // (`algo-pretrade-checks`). A client's on a shared account
                    // is the account's, and the venue enforces it
                    // (`shared-account-orders`).
                    r: client.is_some() && (p.reduce_only || p.venue_reduce_only),
                    t: OrderKind::limit(match p.time_in_force {
                        TimeInForce::Gtc => "Gtc",
                        TimeInForce::Ioc => "Ioc",
                        TimeInForce::Alo => "Alo",
                    }),
                    c: Some(p.cloid.clone()),
                };
                let action = Action::Order {
                    orders: vec![order],
                    grouping: Grouping::Na,
                };
                self.executed.insert(p.cloid.clone());
                self.cancelled_all
                    .remove(&(alias.to_string(), m.strategy.clone()));
                // An algo's as a client's: a fill names its order by the
                // venue's id alone, and an order that fills at once is never
                // in an order set to teach it.
                self.placed(alias, &action, &p.cloid).await
            }
            Command::Amend {
                cloid,
                ticker,
                dex,
                side,
                price,
                size,
                venue_reduce_only,
            } => {
                let coin = Assets::coin(ticker.as_str(), dex.as_deref());
                let Some((asset, _)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                self.cancelled_all
                    .remove(&(alias.to_string(), m.strategy.clone()));
                let action = Action::BatchModify {
                    modifies: vec![Modify {
                        oid: Oid::Cloid(cloid.clone()),
                        order: OrderWire {
                            a: asset,
                            b: *side == Side::Bid,
                            p: wire(*price),
                            s: wire(*size),
                            r: client.is_some() && *venue_reduce_only,
                            t: OrderKind::limit("Gtc"),
                            c: Some(cloid.clone()),
                        },
                    }],
                };
                self.answered(alias, &action).await
            }
            Command::Cancel { cloid, ticker, dex } => {
                let coin = Assets::coin(ticker.as_str(), dex.as_deref());
                let Some((asset, _)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let action = Action::CancelByCloid {
                    cancels: vec![CancelByCloid {
                        asset,
                        cloid: cloid.clone(),
                    }],
                };
                self.answered(alias, &action).await
            }
            Command::CancelStrategy => {
                // A client's cancel-all: its own client orders, and no order
                // placed by hand or by another client.
                if let Some((_, number)) = client {
                    return self
                        .cancel_open(alias, move |cloid| {
                            matches!(Placed::of(cloid), Placed::Client(id) if id.number == number)
                        })
                        .await;
                }
                let Some(number) = self.numbers.get(&m.strategy).copied() else {
                    return Outcome::Refused(format!(
                        "no algo record holds {}: nothing of it to cancel",
                        m.strategy
                    ));
                };
                // **A cancel-all that waited behind another is already
                // done**: one this strategy sent before the last one began,
                // with nothing placed for it since, has nothing left to
                // cancel. A queue of them is then worked off with one read of
                // the open orders, not one each, which is what the venue's
                // budget is spent on.
                let key = (alias.to_string(), m.strategy.clone());
                let received_ms = u64::try_from(m.received_micros / 1000).unwrap_or(u64::MAX);
                if self
                    .cancelled_all
                    .get(&key)
                    .is_some_and(|began| received_ms.saturating_add(CANCEL_ALL_MARGIN_MS) < *began)
                {
                    return Outcome::Repeat;
                }
                let began = now_ms();
                let outcome = self
                    .cancel_open(alias, |cloid| {
                        cloid
                            .and_then(AlgoId::decode)
                            .is_some_and(|id| id.number == number)
                    })
                    .await;
                if matches!(outcome, Outcome::Sent(_)) {
                    self.cancelled_all.insert(key, began);
                }
                outcome
            }
        }
    }

    /// Whether the venue knows an order by its client id.
    async fn known(&self, sub: Address, cloid: &str) -> bool {
        self.venue
            .info(json!({"type": "orderStatus", "user": sub.text(), "oid": cloid}))
            .await
            .is_ok_and(|v| v["status"] == "order")
    }

    /// Send, and read the venue's answer to one action.
    async fn answered(&mut self, alias: &str, action: &Action) -> Outcome {
        match self.send(alias, action).await {
            Err(why) => Outcome::Failed(why),
            Ok(answer) => read(&answer),
        }
    }

    /// Send a placement, an algo's or a client's, and keep the venue's id of
    /// the order it made beside its client id: resting or filled at once.
    async fn placed(&mut self, alias: &str, action: &Action, cloid: &str) -> Outcome {
        match self.send(alias, action).await {
            Err(why) => Outcome::Failed(why),
            Ok(answer) => {
                let status = &answer["response"]["data"]["statuses"][0];
                let oid = status["resting"]["oid"]
                    .as_u64()
                    .or_else(|| status["filled"]["oid"].as_u64());
                if let Some(oid) = oid {
                    self.learned.push((oid.to_string(), cloid.to_string()));
                }
                read(&answer)
            }
        }
    }

    /// Every open order on `alias`'s sub-account, on every dex it trades.
    async fn open_on(&self, sub: Address) -> Result<Vec<Value>, String> {
        open_orders(&self.venue, sub, &self.assets).await
    }

    /// **Cancel each open order on `alias` that `which` picks**, by its
    /// client id where it has one; how many, as the venue answered.
    async fn cancel_open(&mut self, alias: &str, which: impl Fn(Option<&str>) -> bool) -> Outcome {
        let Some(sub) = self.sub(alias) else {
            return Outcome::Refused(format!("`{alias}` is not an execution account"));
        };
        let open = match self.open_on(sub).await {
            Ok(open) => open,
            Err(e) => return Outcome::Failed(e),
        };
        let mut cancels = Vec::new();
        for o in &open {
            if !which(o["cloid"].as_str()) {
                continue;
            }
            let (Some(coin), Some(oid)) = (o["coin"].as_str(), o["oid"].as_u64()) else {
                continue;
            };
            match self.assets.of(coin) {
                Some((a, _)) => cancels.push(CancelOne { a, o: oid }),
                None => self.fail(format!(
                    "an open order on {alias} is on {coin}, which the venue does not list"
                )),
            }
        }
        if cancels.is_empty() {
            return Outcome::Sent("nothing open to cancel".into());
        }
        let n = cancels.len();
        match self.answered(alias, &Action::Cancel { cancels }).await {
            Outcome::Sent(_) => Outcome::Sent(format!("{n} cancelled")),
            other => other,
        }
    }

    /// **The start cancel** (`execution-gateway`): every open order on every
    /// algo account cancelled, and on every shared account each open order
    /// bearing a galata mark and no other; asked again until none of those is
    /// open. Nothing new is sent before this returns `Ok`.
    pub async fn start_cancel(&mut self) -> Result<(), String> {
        let aliases: Vec<String> = self.accounts.0.keys().cloned().collect();
        for alias in aliases {
            let sub = self.sub(&alias).expect("listed");
            // On a shared account, what was placed by hand is left resting
            // and is not waited for.
            let shared = self.shared.is_shared(&alias);
            let galatas = self.galatas();
            let mine = |cloid: Option<&str>| !shared || galatas(cloid);
            let mut clean = false;
            for _ in 0..5 {
                let open = self.open_on(sub).await?;
                if !open.iter().any(|o| mine(o["cloid"].as_str())) {
                    clean = true;
                    break;
                }
                if let Outcome::Failed(why) | Outcome::VenueRefused(why) =
                    self.cancel_open(&alias, &mine).await
                {
                    self.fail(why);
                }
            }
            if !clean {
                return Err(format!(
                    "{alias} still holds open orders after five cancels: nothing new is sent"
                ));
            }
            self.account(&alias).started_clean = true;
        }
        Ok(())
    }

    /// **Ask for, or renew, the venue deadline** on each algo account. A
    /// refusal is stated in the report and does not stop trading. None is
    /// asked for on a shared account: the venue's deadline cancels every
    /// order on the account, the ones placed by hand with it.
    pub async fn deadline(&mut self) {
        let aliases: Vec<String> = self.accounts.0.keys().cloned().collect();
        for alias in aliases {
            if self.shared.is_shared(&alias) {
                let a = self.account(&alias);
                a.deadline_until_ms = None;
                a.deadline_refused = None;
                a.deadline_unused = Some(NO_DEADLINE_ON_SHARED.into());
                continue;
            }
            let until = now_ms() + DEADLINE_AHEAD_MS;
            let action = Action::ScheduleCancel { time: Some(until) };
            let outcome = self.answered(&alias, &action).await;
            let a = self.account(&alias);
            match outcome {
                Outcome::Sent(_) => {
                    a.deadline_until_ms = Some(until);
                    a.deadline_refused = None;
                }
                Outcome::VenueRefused(why) | Outcome::Failed(why) => {
                    a.deadline_until_ms = None;
                    a.deadline_refused = Some(why);
                }
                _ => {}
            }
        }
    }

    /// Whether any account's deadline is set: then it is renewed every 20 s.
    pub fn deadline_set(&self) -> bool {
        self.report
            .accounts
            .values()
            .any(|a| a.deadline_until_ms.is_some())
    }

    /// **Each account's mode and margin** (`execution-gateway`, "Margin and
    /// the venue's action cap follow the account's mode"): a unified or
    /// portfolio-margin account's USDC is a spot balance and its actions are
    /// capped a day. The margin, in USDC, by alias; never reported.
    pub async fn margins(&mut self) -> BTreeMap<String, Decimal> {
        let mut out = BTreeMap::new();
        let aliases: Vec<(String, Address)> = self
            .accounts
            .0
            .iter()
            .map(|(a, s)| (a.clone(), *s))
            .collect();
        for (alias, sub) in aliases {
            let mode = self
                .venue
                .info(json!({"type": "userAbstraction", "user": sub.text()}))
                .await
                .ok()
                .and_then(|v| v.as_str().map(str::to_string));
            let pooled = matches!(mode.as_deref(), Some("unifiedAccount" | "portfolioMargin"));
            let margin = if pooled {
                self.venue
                    .info(json!({"type": "spotClearinghouseState", "user": sub.text()}))
                    .await
                    .ok()
                    .and_then(|v| {
                        v["balances"]
                            .as_array()?
                            .iter()
                            .find(|b| b["coin"] == "USDC")?["total"]
                            .as_str()?
                            .parse::<Decimal>()
                            .ok()
                    })
            } else {
                self.venue
                    .info(json!({"type": "clearinghouseState", "user": sub.text()}))
                    .await
                    .ok()
                    .and_then(|v| v["withdrawable"].as_str()?.parse::<Decimal>().ok())
            };
            let a = self.account(&alias);
            a.mode = mode;
            a.daily_cap = pooled.then_some(UNIFIED_DAILY_ACTIONS);
            out.insert(alias, margin.unwrap_or_default());
        }
        out
    }

    /// **A halt or a resume** (`execution-gateway`): a halt cancels every open
    /// order on an algo account, on a shared account each one bearing a
    /// galata mark and no other, and refuses new ones until resumed.
    pub async fn set_halt(&mut self, alias: &str, halted: bool) -> Option<Outcome> {
        self.sub(alias)?;
        self.account(alias).halted = halted;
        if halted {
            let first = self.halted.insert(alias.to_string());
            if first {
                if self.shared.is_shared(alias) {
                    let mine = self.galatas();
                    return Some(self.cancel_open(alias, mine).await);
                }
                return Some(self.cancel_open(alias, |_| true).await);
            }
        } else {
            self.halted.remove(alias);
        }
        None
    }
}

impl<V: Venue> Admits for Exec<V> {
    fn declared(&self) -> Vec<String> {
        self.accounts.0.keys().cloned().collect()
    }
    fn shared_accounts(&self) -> &Shared {
        &self.shared
    }
    fn is_halted(&self, alias: &str) -> bool {
        self.halted.contains(alias)
    }
    fn capped_now(&self, alias: &str) -> Option<String> {
        self.capped(alias)
    }
    fn algo_view(&self, alias: &str, strategy: &str) -> checks::View {
        self.view(alias, strategy)
    }
    fn shared_view(&self, alias: &str, client: &str) -> checks::ClientView {
        self.client_view(alias, client)
    }
    fn algo_limits(&self, strategy: &str) -> Option<&checks::AlgoLimits> {
        self.limits.get(strategy)
    }
    fn gate_of(&self) -> Option<&Gate> {
        self.gate.as_ref()
    }
}

/// The venue's answer to one action, as an outcome.
fn read(answer: &Value) -> Outcome {
    if answer["status"] != "ok" {
        let why = answer["response"]
            .as_str()
            .map(str::to_string)
            .unwrap_or_else(|| answer.to_string());
        return Outcome::VenueRefused(why);
    }
    let statuses = answer["response"]["data"]["statuses"].as_array();
    let first = statuses.and_then(|s| s.first());
    match first {
        Some(s) if s["error"].is_string() => {
            Outcome::VenueRefused(s["error"].as_str().unwrap_or_default().to_string())
        }
        Some(s) if s.get("resting").is_some() => Outcome::Sent("resting".into()),
        Some(s) if s.get("filled").is_some() => Outcome::Sent("filled".into()),
        Some(s) if s.as_str() == Some("success") => Outcome::Sent("cancelled".into()),
        Some(s) => Outcome::Sent(s.to_string()),
        None => Outcome::Sent("accepted".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sign::{ApiKey, Network};
    use crate::standin::Standin;
    use galata_wire::exec::Place;
    use galata_wire::{Account, Ticker, Venue as VenueName};
    use std::str::FromStr;

    const SUB: &str = "0x2222222222222222222222222222222222222222";

    async fn exec(v: &Standin) -> Exec<Standin> {
        let accounts = Resolved(BTreeMap::from([(
            "acct_s1".to_string(),
            Address::parse(SUB).unwrap(),
        )]));
        let assets = Assets::load(v, &["xyz".to_string()]).await.unwrap();
        let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
        let mut e = Exec::new("hyperliquid", v.clone(), signer, accounts, assets, 0.9);
        e.set_numbers(BTreeMap::from([
            ("s1".to_string(), 7),
            ("s2".to_string(), 8),
        ]));
        let roomy = checks::Limits {
            order_usd: Decimal::from(1_000_000),
            instrument_usd: Decimal::from(1_000_000),
            gross_usd: Decimal::from(1_000_000),
        };
        e.set_limits(BTreeMap::from([
            ("s1".to_string(), checks::AlgoLimits::flat(roomy)),
            ("s2".to_string(), checks::AlgoLimits::flat(roomy)),
        ]));
        e.report.accounts.get_mut("acct_s1").unwrap().window_rebuilt = true;
        e
    }

    fn cloid(number: u16, seq: u64) -> String {
        AlgoId {
            number,
            run: 1,
            seq,
        }
        .to_cloid()
    }

    fn message(alias: &str, strategy: &str, command: Command) -> Message {
        Message {
            schema: SCHEMA,
            venue: VenueName::new("hyperliquid").unwrap(),
            alias: Account::new(alias).unwrap(),
            algo: "a1".into(),
            client: None,
            strategy: strategy.into(),
            received_micros: 1,
            command,
        }
    }

    fn place(c: &str, ticker: &str, dex: Option<&str>) -> Command {
        Command::Place(Place {
            cloid: c.into(),
            ticker: Ticker::new(ticker).unwrap(),
            dex: dex.map(str::to_string),
            side: Side::Bid,
            size: Decimal::from_str("0.00100").unwrap(),
            price: Decimal::from_str("41000.0").unwrap(),
            time_in_force: TimeInForce::Alo,
            reduce_only: false,
            venue_reduce_only: false,
        })
    }

    // --- A command that waited too long adds no order (`execution-gateway`).

    const T: i64 = 1_797_071_220_000_000;

    fn received(at_micros: i64, command: Command) -> Message {
        Message {
            received_micros: at_micros,
            ..message("main_s1", "s", command)
        }
    }

    fn amend(c: &str) -> Command {
        Command::Amend {
            cloid: c.into(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Bid,
            price: Decimal::from_str("41000.0").unwrap(),
            size: Decimal::from_str("0.00100").unwrap(),
            venue_reduce_only: false,
        }
    }

    fn cancel(c: &str) -> Command {
        Command::Cancel {
            cloid: c.into(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
        }
    }

    #[test]
    fn a_placement_or_an_amendment_that_waited_past_the_limit_is_refused_unsigned() {
        let limit = i64::try_from(COMMAND_STALE.as_micros()).unwrap();
        let late = T + limit + 1;
        for command in [place(&cloid(3, 1), "BTC", None), amend(&cloid(3, 1))] {
            let Some(Outcome::Refused(why)) = too_old(&received(T, command), late) else {
                panic!("a command past the limit is refused here, before anything is signed");
            };
            assert!(why.contains("waited 30 s"), "{why}");
            assert!(why.contains("past the 30 s"), "{why}");
        }
    }

    #[test]
    fn a_command_within_the_limit_is_not_refused_for_its_age() {
        let limit = i64::try_from(COMMAND_STALE.as_micros()).unwrap();
        let m = received(T, place(&cloid(3, 1), "BTC", None));
        assert_eq!(too_old(&m, T), None);
        assert_eq!(
            too_old(&m, T + limit),
            None,
            "at the limit it is still sent"
        );
        // A clock a little behind galata-markets' never makes one too old.
        assert_eq!(too_old(&m, T - 5_000_000), None);
    }

    #[test]
    fn a_cancel_is_never_too_old() {
        let hours_later = T + 6 * 3_600_000_000;
        assert_eq!(
            too_old(&received(T, cancel(&cloid(3, 1))), hours_later),
            None,
            "dropping a cancel could leave an order resting"
        );
        assert_eq!(
            too_old(&received(T, Command::CancelStrategy), hours_later),
            None
        );
    }

    // --- Nothing from before a start is sent (`skip-commands-before-start`).

    #[test]
    fn on_an_algo_account_what_was_received_before_the_start_is_not_executed() {
        let started = T;
        let before = T - 1;
        for adds in [place(&cloid(3, 1), "BTC", None), amend(&cloid(3, 1))] {
            let Some(Outcome::Refused(why)) = before_start(&received(before, adds), started, false)
            else {
                panic!("a placement from before the start is refused unsigned");
            };
            assert!(why.contains("before galata-exec started"), "{why}");
        }
        for cancels in [cancel(&cloid(3, 1)), Command::CancelStrategy] {
            assert_eq!(
                before_start(&received(before, cancels), started, false),
                Some(Outcome::Repeat),
                "the start cancel left it nothing to cancel"
            );
        }
    }

    #[test]
    fn what_is_received_from_the_start_on_is_executed() {
        for command in [
            place(&cloid(3, 1), "BTC", None),
            cancel(&cloid(3, 1)),
            Command::CancelStrategy,
        ] {
            assert_eq!(before_start(&received(T, command.clone()), T, false), None);
            assert_eq!(before_start(&received(T + 1, command), T, false), None);
        }
    }

    #[test]
    fn a_shared_accounts_commands_from_before_the_start_are_executed() {
        // Its start cancel leaves orders standing: a cancel may be of one.
        for command in [
            place(&cloid(3, 1), "BTC", None),
            cancel(&cloid(3, 1)),
            Command::CancelStrategy,
        ] {
            assert_eq!(
                before_start(&received(T - 60_000_000, command), T, true),
                None
            );
        }
    }

    // --- A cancel-all that waited behind another is already done
    //     (`keep-exec-up`).

    fn reads_of_open_orders(v: &Standin) -> usize {
        v.with(|s| s.asked.iter().filter(|k| *k == "openOrders").count())
    }

    fn now_micros() -> i64 {
        (now_ms() * 1_000) as i64
    }

    #[tokio::test]
    async fn a_queue_of_cancel_alls_is_worked_off_with_one_read_of_the_open_orders() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.handle(
            &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        // Fifty of them, all sent a minute ago.
        let waited = received(now_micros() - 60_000_000, Command::CancelStrategy);
        let waited = Message {
            alias: Account::new("acct_s1").unwrap(),
            strategy: "s1".into(),
            ..waited
        };
        let before = reads_of_open_orders(&v);
        assert_eq!(
            e.handle(&waited, false).await,
            Outcome::Sent("1 cancelled".into())
        );
        let one = reads_of_open_orders(&v) - before;
        for _ in 0..49 {
            assert_eq!(e.handle(&waited, false).await, Outcome::Repeat);
        }
        assert_eq!(
            reads_of_open_orders(&v) - before,
            one,
            "the venue is asked once"
        );
        assert!(v.open_on(SUB).is_empty());
    }

    #[tokio::test]
    async fn a_cancel_all_sent_after_the_last_one_began_is_executed() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let all = |at| Message {
            alias: Account::new("acct_s1").unwrap(),
            strategy: "s1".into(),
            ..received(at, Command::CancelStrategy)
        };
        assert!(matches!(
            e.handle(&all(now_micros()), false).await,
            Outcome::Sent(_)
        ));
        let before = reads_of_open_orders(&v);
        // Received after it began, and one received just before it, inside
        // the margin kept for the two clocks.
        let later = all(now_micros() + 5_000_000);
        assert!(matches!(e.handle(&later, false).await, Outcome::Sent(_)));
        assert!(
            reads_of_open_orders(&v) > before,
            "it is not taken for a repeat"
        );
    }

    #[tokio::test]
    async fn a_placement_since_the_last_cancel_all_means_the_next_one_is_executed() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let waited = Message {
            alias: Account::new("acct_s1").unwrap(),
            strategy: "s1".into(),
            ..received(now_micros() - 60_000_000, Command::CancelStrategy)
        };
        assert!(matches!(e.handle(&waited, false).await, Outcome::Sent(_)));
        e.handle(
            &message("acct_s1", "s1", place(&cloid(7, 2), "BTC", None)),
            false,
        )
        .await;
        assert_eq!(v.open_on(SUB).len(), 1);
        // As old as the first, and behind a placement: it cancels that order.
        assert_eq!(
            e.handle(&waited, false).await,
            Outcome::Sent("1 cancelled".into())
        );
        assert!(v.open_on(SUB).is_empty());
        // Another strategy's is its own.
        let other = Message {
            strategy: "s2".into(),
            ..waited.clone()
        };
        assert!(matches!(e.handle(&other, false).await, Outcome::Sent(_)));
    }

    // --- The venue's id of an algo's order is kept at its placement
    //     (`reattribute-unanswered-algo-fills`).

    #[tokio::test]
    async fn an_algos_placement_teaches_its_venue_order_id_resting_or_filled() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        // Resting: the id the venue gave it, handed over once.
        e.handle(
            &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        let resting = v.open_on(SUB)[0].oid.to_string();
        assert_eq!(e.take_learned(), vec![(resting, cloid(7, 1))]);
        assert!(e.take_learned().is_empty(), "handed over once");
        // Filled at once: never open, and its id is kept all the same.
        v.with(|s| s.filling = true);
        let outcome = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 2), "BTC", None)),
                false,
            )
            .await;
        assert_eq!(outcome, Outcome::Sent("filled".into()));
        let filled = v.with(|s| s.filled[SUB][0].oid).to_string();
        assert_eq!(e.take_learned(), vec![(filled, cloid(7, 2))]);
    }

    /// The incident of 2026-12-08: an order priced through the touch fills
    /// at once, is never in an order set, and the venue cannot be asked
    /// whose it is when its fill arrives.
    #[tokio::test]
    async fn an_algos_order_that_fills_at_once_is_its_own_with_the_venue_silent() {
        use crate::window::{FillIn, Window, strategy_by_number};
        let v = Standin::default();
        let mut e = exec(&v).await;
        v.with(|s| s.filling = true);
        e.handle(
            &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        let oid = v.with(|s| s.filled[SUB][0].oid).to_string();
        // As the loop does after every command.
        let mut w = Window::adopting(60_000);
        let of = strategy_by_number(e.numbers());
        for (order_id, c) in e.take_learned() {
            assert!(
                w.settle(&order_id, &c, &of).is_none(),
                "nothing held to move yet"
            );
        }
        // The fill, stated by the account window with no client id, while
        // the venue answers no read.
        v.with(|s| s.silent.push("orderStatus".into()));
        let fill = FillIn {
            coin: "BTC".into(),
            side: Side::Bid,
            size: Decimal::from_str("0.001").unwrap(),
            price: Decimal::from_str("41000").unwrap(),
            order_id: oid,
            cloid: None,
            trade_id: "t1".into(),
            time_ms: 5,
            fee: None,
        };
        let sub = Address::parse(SUB).unwrap();
        let (strategy, published) = crate::bus::take_account_fill(&v, sub, &mut w, fill, &of)
            .await
            .unwrap();
        assert_eq!(strategy.as_deref(), Some("s1"));
        assert_eq!(published.cloid, cloid(7, 1));
        assert_eq!(
            w.positions("s1")[0].size,
            Decimal::from_str("0.001").unwrap()
        );
        assert!(w.no_algo.is_empty() && w.undetermined().is_empty() && w.hand().is_empty());
    }

    #[tokio::test]
    async fn a_refused_placement_teaches_nothing() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        v.with(|s| s.refusing = Some("Insufficient margin to place order.".into()));
        let outcome = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false,
            )
            .await;
        assert!(matches!(outcome, Outcome::VenueRefused(_)), "{outcome:?}");
        assert!(e.take_learned().is_empty());
    }

    #[tokio::test]
    async fn a_placement_is_signed_on_its_sub_account_once_and_never_reduce_only() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let m = message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None));
        assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
        assert_eq!(e.handle(&m, false).await, Outcome::Repeat);
        let sent = v.with(|s| s.sent.clone());
        assert_eq!(sent.len(), 1, "sent once");
        assert_eq!(sent[0]["vaultAddress"], SUB);
        let order = &sent[0]["action"]["orders"][0];
        assert_eq!(
            (order["p"].as_str(), order["s"].as_str()),
            (Some("41000"), Some("0.001"))
        );
        assert_eq!(order["r"], false, "reduce-only is never the venue's");
        assert_eq!(order["t"]["limit"]["tif"], "Alo");
        let (id, outcome) = e.report.last_command.clone().unwrap();
        assert!(id.ends_with(&cloid(7, 1)));
        assert_eq!(outcome, Outcome::Repeat);
    }

    // --- The hand's position on an algo account
    //     (`adopt-hand-positions-on-algo-accounts`).

    /// A window holding +3.14159 BTC no fill states, as the venue's at 1 s.
    fn hand_held() -> crate::window::Window {
        let mut w = crate::window::Window::adopting(60_000);
        w.rebuilt = true;
        w.venue_holds(
            BTreeMap::from([("BTC".to_string(), Decimal::from_str("3.14159").unwrap())]),
            1_000,
        );
        w
    }

    #[tokio::test]
    async fn an_algos_order_is_refused_inside_the_grace_and_sent_once_the_coin_is_adopted() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let mut w = hand_held();
        w.reconcile(1_000 + crate::window::SETTLE_MS);
        e.set_window("acct_s1", &w, None);
        let first = message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None));
        match e.handle(&first, false).await {
            Outcome::Refused(why) => assert!(why.contains("BTC is mismatched"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert!(e.report.accounts["acct_s1"].hand.is_empty());

        w.reconcile(61_000);
        e.set_window("acct_s1", &w, None);
        let second = message("acct_s1", "s1", place(&cloid(7, 2), "BTC", None));
        assert_eq!(
            e.handle(&second, false).await,
            Outcome::Sent("resting".into())
        );
        assert_eq!(
            v.with(|s| s.sent.len()),
            1,
            "the algo's order, and none for the adoption"
        );

        // The report names the coin and the time, never the size.
        let report = serde_json::to_value(&e.report).unwrap();
        let account = &report["accounts"]["acct_s1"];
        assert_eq!(account["hand"], serde_json::json!(["BTC"]));
        assert_eq!(
            account["adoptions"],
            serde_json::json!([{"coin": "BTC", "at_ms": 61_000}])
        );
        assert_eq!(account["mismatched"], serde_json::json!([]));
        assert!(!report.to_string().contains("3.14159"), "{report}");
        // An account with none states neither field.
        let mut plain = exec(&v).await;
        plain.set_window("acct_s1", &crate::window::Window::default(), None);
        let text = serde_json::to_string(&plain.report).unwrap();
        assert!(
            !text.contains("hand") && !text.contains("adoptions"),
            "{text}"
        );
    }

    // --- A coin one algo owns (`resync-algo-to-venue`).

    #[tokio::test]
    async fn the_report_states_a_resync_by_its_algo_coin_and_time_and_sends_nothing() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.set_names(BTreeMap::from([("s1".to_string(), "a1".to_string())]));
        let mut w = hand_held();
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        // The difference stands for the grace: it is s1's, not the hand's.
        w.reconcile(61_000);
        e.set_window("acct_s1", &w, None);
        assert_eq!(v.with(|s| s.sent.len()), 0, "no order and no cancel");
        let report = serde_json::to_value(&e.report).unwrap();
        let account = &report["accounts"]["acct_s1"];
        assert_eq!(
            account["resyncs"],
            serde_json::json!([{"algo": "a1", "coin": "BTC", "at_ms": 61_000, "by": "adoption"}])
        );
        assert!(account.get("hand").is_none(), "the hand holds no BTC");
        assert!(account.get("adoptions").is_none());
        assert_eq!(account["mismatched"], serde_json::json!([]));
        assert!(!report.to_string().contains("3.14159"), "{report}");
        // Its own order is taken against the position it now holds.
        let order = message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None));
        assert_eq!(
            e.handle(&order, false).await,
            Outcome::Sent("resting".into())
        );
        // An account with none states no resync.
        let mut plain = exec(&v).await;
        plain.set_window("acct_s1", &crate::window::Window::default(), None);
        assert!(
            !serde_json::to_string(&plain.report)
                .unwrap()
                .contains("resyncs")
        );
    }

    #[tokio::test]
    async fn the_report_states_an_undetermined_fills_coin_and_time_and_no_size() {
        use crate::window::{FillIn, Window, strategy_by_number};
        let v = Standin::default();
        let mut e = exec(&v).await;
        let of = strategy_by_number(e.numbers());
        let mut w = Window::adopting(60_000);
        w.take_unanswered(
            FillIn {
                coin: "ETH".into(),
                side: Side::Ask,
                size: Decimal::from_str("3.14159").unwrap(),
                price: Decimal::from_str("2000").unwrap(),
                order_id: "o1".into(),
                cloid: None,
                trade_id: "t1".into(),
                time_ms: 7_000,
                fee: None,
            },
            &of,
        );
        e.set_window("acct_s1", &w, None);
        let report = serde_json::to_value(&e.report).unwrap();
        let account = &report["accounts"]["acct_s1"];
        assert_eq!(account["undetermined"], serde_json::json!({"ETH": 7_000}));
        assert_eq!(account["no_algo_fills"], serde_json::json!({}));
        assert!(!report.to_string().contains("3.14159"), "{report}");
        // Moved to its algo: the coin leaves the statement, and the field
        // with it, so a reader from before it sees the report it always did.
        w.settle("o1", &cloid(7, 1), &of).expect("moved");
        e.set_window("acct_s1", &w, None);
        let text = serde_json::to_string(&e.report).unwrap();
        assert!(!text.contains("undetermined"), "{text}");
    }

    #[tokio::test]
    async fn the_hands_position_is_no_strategys_to_reduce_or_to_count() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let mut w = hand_held();
        w.reconcile(61_000);
        e.set_window("acct_s1", &w, None);
        assert!(w.positions("s1").is_empty() && w.strategies().is_empty());
        // s1 holds nothing: its reduce-only sell has nothing to reduce,
        // whatever the hand holds.
        let reduce = Command::Place(Place {
            cloid: cloid(7, 1),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Ask,
            size: Decimal::from_str("0.00100").unwrap(),
            price: Decimal::from_str("41000.0").unwrap(),
            time_in_force: TimeInForce::Alo,
            reduce_only: true,
            venue_reduce_only: false,
        });
        match e.handle(&message("acct_s1", "s1", reduce), false).await {
            Outcome::Refused(why) => assert!(why.contains("reduce"), "{why}"),
            other => panic!("{other:?}"),
        }
        assert!(v.with(|s| s.sent.is_empty()));
        // An algo's instrument limit is on its own position: the hand's
        // +3.14159 BTC, worth far more than 100, does not count against it.
        let tight = checks::Limits {
            order_usd: Decimal::from(100),
            instrument_usd: Decimal::from(100),
            gross_usd: Decimal::from(100),
        };
        e.set_limits(BTreeMap::from([(
            "s1".to_string(),
            checks::AlgoLimits::flat(tight),
        )]));
        let buy = message("acct_s1", "s1", place(&cloid(7, 2), "BTC", None));
        assert_eq!(e.handle(&buy, false).await, Outcome::Sent("resting".into()));
    }

    #[tokio::test]
    async fn a_redelivered_placement_the_venue_knows_is_a_repeat() {
        let v = Standin::default();
        let c = cloid(7, 2);
        v.rest(SUB, Some(&c));
        let mut e = exec(&v).await;
        let m = message("acct_s1", "s1", place(&c, "BTC", None));
        assert_eq!(e.handle(&m, true).await, Outcome::Repeat);
        assert!(v.with(|s| s.sent.is_empty()));
    }

    #[tokio::test]
    async fn the_master_or_any_undeclared_account_is_refused_unsigned() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let m = message("acct", "s1", place(&cloid(7, 3), "BTC", None));
        let Outcome::Refused(why) = e.handle(&m, false).await else {
            panic!("not refused")
        };
        assert!(why.contains("`acct` is not an execution account"), "{why}");
        assert!(v.with(|s| s.sent.is_empty()));
    }

    #[tokio::test]
    async fn a_dex_instrument_takes_its_dex_asset_number() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let m = message("acct_s1", "s1", place(&cloid(7, 4), "XYZ100", Some("xyz")));
        assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
        assert_eq!(
            v.with(|s| s.sent[0]["action"]["orders"][0]["a"].clone()),
            110_000
        );
    }

    #[tokio::test]
    async fn the_start_cancel_clears_what_an_earlier_run_left() {
        let v = Standin::default();
        v.rest(SUB, Some(&cloid(7, 9)));
        v.rest(SUB, None);
        let mut e = exec(&v).await;
        e.start_cancel().await.unwrap();
        assert!(v.open_on(SUB).is_empty());
        assert!(e.report.accounts["acct_s1"].started_clean);
    }

    #[tokio::test]
    async fn orders_on_the_xyz_dex_are_cancelled_as_the_main_dexs_are() {
        // 2026-12-03: an algo's xyz orders rested through every cancel, the
        // halt's included; the venue lists a dex's orders only when asked.
        let v = Standin::default();
        v.rest(SUB, Some(&cloid(7, 1)));
        v.rest_xyz(SUB, Some(&cloid(7, 2)));
        let mut e = exec(&v).await;
        e.start_cancel().await.unwrap();
        assert!(v.open_on(SUB).is_empty(), "the start cancel, on both dexes");
        v.rest(SUB, Some(&cloid(7, 3)));
        v.rest_xyz(SUB, Some(&cloid(8, 4)));
        e.set_halt("acct_s1", true).await;
        assert!(v.open_on(SUB).is_empty(), "the halt, on both dexes");
    }

    #[tokio::test]
    async fn a_halt_cancels_all_refuses_new_orders_and_still_sends_cancels() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.handle(
            &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        e.handle(
            &message("acct_s1", "s2", place(&cloid(8, 1), "BTC", None)),
            false,
        )
        .await;
        e.set_halt("acct_s1", true).await;
        assert!(v.open_on(SUB).is_empty(), "every order cancelled");
        let refused = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 2), "BTC", None)),
                false,
            )
            .await;
        assert!(
            matches!(refused, Outcome::Refused(ref w) if w.contains("halted")),
            "{refused:?}"
        );
        let cancel = Command::Cancel {
            cloid: cloid(7, 1),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
        };
        let sent_before = v.with(|s| s.sent.len());
        e.handle(&message("acct_s1", "s1", cancel), false).await;
        assert_eq!(
            v.with(|s| s.sent.len()),
            sent_before + 1,
            "a cancel is sent"
        );
        e.set_halt("acct_s1", false).await;
        assert_eq!(
            e.handle(
                &message("acct_s1", "s1", place(&cloid(7, 3), "BTC", None)),
                false
            )
            .await,
            Outcome::Sent("resting".into())
        );
    }

    #[tokio::test]
    async fn cancelling_a_strategy_leaves_the_others_orders() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        for (strategy, c) in [
            ("s1", cloid(7, 1)),
            ("s1", cloid(7, 2)),
            ("s2", cloid(8, 1)),
        ] {
            e.handle(&message("acct_s1", strategy, place(&c, "BTC", None)), false)
                .await;
        }
        let outcome = e
            .handle(&message("acct_s1", "s1", Command::CancelStrategy), false)
            .await;
        assert_eq!(outcome, Outcome::Sent("2 cancelled".into()));
        let left: Vec<_> = v.open_on(SUB).into_iter().filter_map(|o| o.cloid).collect();
        assert_eq!(left, vec![cloid(8, 1)]);
    }

    #[tokio::test]
    async fn a_refused_deadline_is_reported_and_trading_goes_on_then_it_is_set() {
        let v = Standin::default();
        v.with(|s| s.deadline_refused = true);
        let mut e = exec(&v).await;
        e.deadline().await;
        let a = &e.report.accounts["acct_s1"];
        assert!(
            a.deadline_refused
                .as_deref()
                .unwrap()
                .contains("enough volume")
        );
        assert!(!e.deadline_set());
        assert_eq!(
            e.handle(
                &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false
            )
            .await,
            Outcome::Sent("resting".into())
        );
        v.with(|s| s.deadline_refused = false);
        e.deadline().await;
        assert!(e.deadline_set());
        assert_eq!(e.report.accounts["acct_s1"].deadline_refused, None);
        assert!(v.with(|s| s.deadlines[SUB].is_some()));
    }

    #[tokio::test]
    async fn a_unified_account_reads_spot_margin_and_stops_new_orders_near_its_cap() {
        let v = Standin::default();
        v.with(|s| {
            s.modes.insert(SUB.into(), "unifiedAccount".into());
            s.spot_usdc.insert(SUB.into(), "10000.0".into());
        });
        let mut e = exec(&v).await;
        let margins = e.margins().await;
        assert_eq!(margins["acct_s1"], Decimal::from(10_000));
        assert_eq!(e.report.accounts["acct_s1"].daily_cap, Some(50_000));
        e.report.accounts.get_mut("acct_s1").unwrap().actions_today = 45_000;
        let refused = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false,
            )
            .await;
        assert!(
            matches!(refused, Outcome::Refused(ref w) if w.contains("45000")),
            "{refused:?}"
        );
        let cancel = Command::Cancel {
            cloid: cloid(7, 1),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
        };
        let outcome = e.handle(&message("acct_s1", "s1", cancel), false).await;
        assert!(
            !matches!(outcome, Outcome::Refused(_)),
            "a cancel is sent: {outcome:?}"
        );
    }

    #[tokio::test]
    async fn galata_exec_checks_again_whatever_reached_the_stream() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let tight = checks::Limits {
            order_usd: Decimal::from(10),
            instrument_usd: Decimal::from(10),
            gross_usd: Decimal::from(10),
        };
        e.set_limits(BTreeMap::from([(
            "s1".to_string(),
            checks::AlgoLimits::flat(tight),
        )]));
        let outcome = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false,
            )
            .await;
        assert!(
            matches!(outcome, Outcome::Refused(ref w) if w.contains("order_usd")),
            "{outcome:?}"
        );
        e.book_mut("acct_s1").untrusted =
            Some("the ledger's stream of acct_s1 is not connected".into());
        let outcome = e
            .handle(
                &message("acct_s1", "s2", place(&cloid(8, 1), "BTC", None)),
                false,
            )
            .await;
        assert!(matches!(outcome, Outcome::Refused(_)), "{outcome:?}");
        assert!(v.with(|s| s.sent.is_empty()), "nothing signed");
    }

    #[tokio::test]
    async fn a_class_figure_is_checked_before_signing_and_follows_the_record() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        // An order of 0.001 BTC at 41,000 is worth 41 USD.
        let record = |majors_order: &str| {
            serde_json::json!({
                "strategy": "s1",
                "limits": {
                    "order_usd": "1000", "instrument_usd": "1000", "gross_usd": "1000",
                    "classes": {"majors": {"order_usd": majors_order}}
                },
                "scope": [{"venue": "hyperliquid", "ticker": "BTC", "class": "majors"}]
            })
        };
        let set = |e: &mut Exec<_>, figure: &str| {
            let limits = checks::algo_limits_of(&record(figure)).unwrap();
            e.set_limits(BTreeMap::from([("s1".to_string(), limits)]));
        };
        set(&mut e, "30");
        let outcome = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false,
            )
            .await;
        assert!(
            matches!(outcome, Outcome::Refused(ref w) if w.contains("order_usd") && w.contains("majors")),
            "the default would pass it: {outcome:?}"
        );
        // The record changes; nothing restarts.
        set(&mut e, "50");
        let outcome = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 2), "BTC", None)),
                false,
            )
            .await;
        assert_eq!(outcome, Outcome::Sent("resting".into()));
    }

    #[tokio::test]
    async fn a_gate_refuses_before_anything_is_signed() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.set_gate(Box::new(|_| Err("over a1's instrument_usd limit".into())));
        let outcome = e
            .handle(
                &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false,
            )
            .await;
        assert_eq!(
            outcome,
            Outcome::Refused("over a1's instrument_usd limit".into())
        );
        assert!(v.with(|s| s.sent.is_empty()));
    }

    #[tokio::test]
    async fn the_report_holds_no_address_size_or_price() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.handle(
            &message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        e.beat();
        let text = serde_json::to_string(&e.report).unwrap();
        assert!(!text.contains(&SUB[2..]), "{text}");
        assert!(!text.contains("41000") && !text.contains("0.001"), "{text}");
    }

    /// **Shared accounts** (`add-exec-shared-accounts`): the master declared
    /// shared beside an algo account, with the client `mcp` named for it.
    mod shared {
        use super::*;
        use galata_wire::client_id::ClientId;
        use galata_wire::shared::{ClientTable, Written};

        const MASTER: &str = "0x1111111111111111111111111111111111111111";
        /// A limit order placed from the desk, under an id of its own.
        const DESK: &str = "0x9f3c00000000000000000000000000ab";

        fn rules(accounts: &[&str]) -> Shared {
            let table = ClientTable {
                accounts: accounts.iter().map(|a| a.to_string()).collect(),
                order_usd: Some("1000".into()),
                instrument_usd: Some("5000".into()),
                price_band_pct: Written::Whole(5),
                orders_per_minute: 10,
            };
            Shared::resolve(
                "hyperliquid",
                &["acct_s1".to_string()],
                &["acct".to_string()],
                &BTreeMap::from([("mcp".to_string(), table)]),
            )
            .unwrap()
        }

        /// An executor of the algo account `acct_s1` and the master `acct`,
        /// with `shared` declared.
        async fn exec_with(v: &Standin, shared: Shared) -> Exec<Standin> {
            v.with(|s| s.master = Some(MASTER.into()));
            let accounts = Resolved(BTreeMap::from([
                ("acct_s1".to_string(), Address::parse(SUB).unwrap()),
                ("acct".to_string(), Address::parse(MASTER).unwrap()),
            ]));
            let assets = Assets::load(v, &["xyz".to_string()]).await.unwrap();
            let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
            let mut e = Exec::new("hyperliquid", v.clone(), signer, accounts, assets, 0.9);
            e.set_shared(shared, Some("acct"));
            e.set_numbers(BTreeMap::from([("s1".to_string(), 7)]));
            let roomy = checks::Limits {
                order_usd: Decimal::from(1_000_000),
                instrument_usd: Decimal::from(1_000_000),
                gross_usd: Decimal::from(1_000_000),
            };
            e.set_limits(BTreeMap::from([(
                "s1".to_string(),
                checks::AlgoLimits::flat(roomy),
            )]));
            for alias in ["acct", "acct_s1"] {
                e.report.accounts.get_mut(alias).unwrap().window_rebuilt = true;
            }
            e
        }

        async fn exec(v: &Standin) -> Exec<Standin> {
            exec_with(v, rules(&["acct"])).await
        }

        /// The venue client id of `mcp`'s order `order`.
        fn mine(order: &str) -> String {
            ClientId::derive(1, order).unwrap().to_cloid()
        }

        fn from_client(alias: &str, command: Command) -> Message {
            Message {
                algo: String::new(),
                client: Some("mcp".into()),
                strategy: "hyperliquid".into(),
                ..message(alias, "hyperliquid", command)
            }
        }

        /// A limit order of `mcp`'s on BTC: `size` at `price`.
        fn order(c: &str, side: Side, size: &str, price: &str, reduce: bool) -> Command {
            Command::Place(Place {
                cloid: c.into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                size: Decimal::from_str(size).unwrap(),
                price: Decimal::from_str(price).unwrap(),
                time_in_force: TimeInForce::Gtc,
                reduce_only: reduce,
                venue_reduce_only: reduce,
            })
        }

        fn buy(c: &str) -> Command {
            order(c, Side::Bid, "1", "100", false)
        }

        fn refused(outcome: Outcome) -> String {
            match outcome {
                Outcome::Refused(why) => why,
                other => panic!("not refused: {other:?}"),
            }
        }

        fn sent(v: &Standin) -> Vec<Value> {
            v.with(|s| s.sent.clone())
        }

        // --- 3.1: the master is signed for only where it is declared shared

        #[tokio::test]
        async fn a_clients_order_on_the_shared_master_names_no_vault() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            let m = from_client("acct", buy(&mine("o-1")));
            assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
            let all = sent(&v);
            assert_eq!(all.len(), 1);
            assert!(all[0]["vaultAddress"].is_null(), "{}", all[0]);
            assert_eq!(all[0]["action"]["orders"][0]["c"], mine("o-1"));
            assert_eq!(v.open_on(MASTER).len(), 1, "it rests on the master");
            // The algo account beside it is signed for as before.
            let algo = message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None));
            assert_eq!(
                e.handle(&algo, false).await,
                Outcome::Sent("resting".into())
            );
            assert_eq!(sent(&v)[1]["vaultAddress"], SUB);
        }

        #[tokio::test]
        async fn a_master_not_declared_shared_takes_nothing_whatever_a_command_asks() {
            let v = Standin::default();
            // The master resolves to no address unless it is declared shared.
            let mut e = super::exec(&v).await;
            for m in [
                from_client("acct", buy(&mine("o-1"))),
                message("acct", "s1", place(&cloid(7, 1), "BTC", None)),
            ] {
                let why = refused(e.handle(&m, false).await);
                assert!(why.contains("`acct` is not an execution account"), "{why}");
            }
            assert!(sent(&v).is_empty());
        }

        // --- 3.2: the start cancel

        #[tokio::test]
        async fn the_start_cancel_on_a_shared_account_cancels_galatas_orders_alone() {
            let v = Standin::default();
            let client = v.rest(MASTER, Some(&mine("o-1")));
            let desk_limit = v.rest(MASTER, Some(DESK));
            let desk_stop = v.rest_stop(MASTER);
            // The algo account: an algo's order and one placed by hand.
            v.rest(SUB, Some(&cloid(7, 1)));
            v.rest(SUB, None);
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();

            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![desk_limit, desk_stop], "the desk's still rest");
            assert!(!left.contains(&client), "the client order is cancelled");
            assert!(
                v.open_on(SUB).is_empty(),
                "an algo account is cleared whole"
            );
            // Clean with the desk's orders resting: they are not waited for.
            assert!(e.report.accounts["acct"].started_clean);
            assert!(e.report.accounts["acct_s1"].started_clean);
            // The master's cancel names no vault, the sub-account's its own.
            let all = sent(&v);
            assert!(all.iter().all(|b| b["action"]["type"] == "cancel"));
            assert!(all.iter().any(|b| b["vaultAddress"].is_null()));
            assert!(all.iter().any(|b| b["vaultAddress"] == SUB));
            // New client orders are then taken.
            let m = from_client("acct", buy(&mine("o-2")));
            assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
        }

        #[tokio::test]
        async fn a_mark_with_a_number_galata_never_gave_is_left_resting() {
            let v = Standin::default();
            // A known algo's order, should one rest there: galata's.
            v.rest(MASTER, Some(&cloid(7, 1)));
            // The marks with numbers nobody holds: the desk's, by chance.
            let unknown_algo = v.rest(MASTER, Some(&cloid(99, 1)));
            let unknown_client = v.rest(MASTER, Some("0x6763ffff000000000000000000000001"));
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![unknown_algo, unknown_client]);
        }

        #[tokio::test]
        async fn the_start_cancel_with_only_desk_orders_sends_nothing() {
            let v = Standin::default();
            v.rest(MASTER, Some(DESK));
            v.rest_stop(MASTER);
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            assert!(sent(&v).is_empty());
            assert_eq!(v.open_on(MASTER).len(), 2);
            assert!(e.report.accounts["acct"].started_clean);
        }

        // --- 3.4: no venue deadline on a shared account

        #[tokio::test]
        async fn no_deadline_is_asked_for_on_a_shared_account() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.deadline().await;
            // Renewed, as the serving loop does while one is set.
            assert!(e.deadline_set());
            e.deadline().await;

            let all = sent(&v);
            assert_eq!(
                all.len(),
                2,
                "asked and renewed, for the algo account alone"
            );
            assert!(all.iter().all(|b| b["action"]["type"] == "scheduleCancel"));
            assert!(all.iter().all(|b| b["vaultAddress"] == SUB), "{all:?}");
            assert!(v.with(|s| !s.deadlines.contains_key(MASTER)));

            let shared = &e.report.accounts["acct"];
            assert_eq!(shared.kind, AccountKind::Shared);
            assert_eq!(shared.deadline_until_ms, None);
            assert_eq!(shared.deadline_refused, None, "not refused: never asked");
            assert_eq!(
                shared.deadline_unused.as_deref(),
                Some(NO_DEADLINE_ON_SHARED)
            );
            let algo = &e.report.accounts["acct_s1"];
            assert_eq!(algo.kind, AccountKind::Algo);
            assert!(algo.deadline_until_ms.is_some());
            assert_eq!(algo.deadline_unused, None);
        }

        #[tokio::test]
        async fn a_shared_account_alone_sets_no_deadline_to_renew() {
            let v = Standin::default();
            v.with(|s| s.master = Some(MASTER.into()));
            let accounts = Resolved(BTreeMap::from([(
                "acct".to_string(),
                Address::parse(MASTER).unwrap(),
            )]));
            let assets = Assets::load(&v, &[]).await.unwrap();
            let signer = Signer::new(ApiKey::parse(&"ab".repeat(32)).unwrap(), Network::Mainnet);
            let mut e = Exec::new("hyperliquid", v.clone(), signer, accounts, assets, 0.9);
            e.set_shared(rules(&["acct"]), Some("acct"));
            e.deadline().await;
            assert!(!e.deadline_set(), "nothing to renew");
            assert!(sent(&v).is_empty());
        }

        // --- 3.6: a client's commands

        #[tokio::test]
        async fn a_client_on_an_algo_account_and_an_algo_on_a_shared_one_are_refused() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            let why = refused(
                e.handle(&from_client("acct_s1", buy(&mine("o-1"))), false)
                    .await,
            );
            assert!(why.contains("`acct_s1` is not a shared account"), "{why}");
            let algo = message("acct", "s1", place(&cloid(7, 1), "BTC", None));
            let why = refused(e.handle(&algo, false).await);
            assert!(why.contains("`acct` is a shared account"), "{why}");
            assert!(why.contains("no algo's"), "{why}");
            // An algo's cancel-all is no more taken there than its orders.
            let why = refused(
                e.handle(&message("acct", "s1", Command::CancelStrategy), false)
                    .await,
            );
            assert!(why.contains("is a shared account"), "{why}");
            assert!(sent(&v).is_empty());
        }

        #[tokio::test]
        async fn a_client_the_configuration_does_not_name_for_the_account_is_refused() {
            let v = Standin::default();
            // `mcp` is granted real orders, and named for no account.
            let mut e = exec_with(&v, rules(&[])).await;
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-1"))), false)
                    .await,
            );
            assert!(why.contains("names `mcp` for no order on acct"), "{why}");
            // A client the configuration does not hold at all.
            let mut stranger = from_client("acct", buy(&mine("o-1")));
            stranger.client = Some("watcher".into());
            let why = refused(e.handle(&stranger, false).await);
            assert!(why.contains("names `watcher` for no order"), "{why}");
            assert!(sent(&v).is_empty());
        }

        #[tokio::test]
        async fn an_order_that_is_not_the_clients_own_is_refused() {
            let v = Standin::default();
            let desk = v.rest(MASTER, Some(DESK));
            let mut e = exec(&v).await;
            for c in [
                DESK.to_string(),
                cloid(7, 1),
                // Another client's number.
                ClientId::derive(2, "o-1").unwrap().to_cloid(),
            ] {
                let why = refused(e.handle(&from_client("acct", buy(&c)), false).await);
                assert!(why.contains("is not a client order of mcp's"), "{why}");
                let cancel = Command::Cancel {
                    cloid: c.clone(),
                    ticker: Ticker::new("BTC").unwrap(),
                    dex: None,
                };
                let why = refused(e.handle(&from_client("acct", cancel), false).await);
                assert!(why.contains("is not a client order of mcp's"), "{why}");
            }
            assert!(sent(&v).is_empty());
            assert_eq!(v.open_on(MASTER)[0].oid, desk, "the desk's order rests");
        }

        #[tokio::test]
        async fn the_clients_limits_are_checked_again_before_signing() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            // 12 at 100 is 1,200 USD against an order limit of 1,000.
            let big = from_client("acct", order(&mine("o-1"), Side::Bid, "12", "100", false));
            let why = refused(e.handle(&big, false).await);
            assert!(why.contains("order_usd"), "{why}");
            // 48 held by hand is 4,800 USD: 5 more would pass 5,000.
            e.book_mut("acct")
                .account
                .insert("BTC".into(), Decimal::from(48));
            let more = from_client("acct", order(&mine("o-2"), Side::Bid, "5", "100", false));
            let why = refused(e.handle(&more, false).await);
            assert!(why.contains("instrument_usd"), "{why}");
            assert!(sent(&v).is_empty(), "neither was signed");
            // Selling to reduce is taken.
            let less = from_client("acct", order(&mine("o-3"), Side::Ask, "5", "100", false));
            assert_eq!(
                e.handle(&less, false).await,
                Outcome::Sent("resting".into())
            );
        }

        #[tokio::test]
        async fn a_missing_limit_refuses_the_order_naming_it_and_cancels_still_go() {
            let v = Standin::default();
            let table = ClientTable {
                accounts: vec!["acct".into()],
                order_usd: Some("1000".into()),
                instrument_usd: None,
                price_band_pct: Written::Whole(5),
                orders_per_minute: 10,
            };
            let shared = Shared::resolve(
                "hyperliquid",
                &["acct_s1".to_string()],
                &["acct".to_string()],
                &BTreeMap::from([("mcp".to_string(), table)]),
            )
            .unwrap();
            v.rest(MASTER, Some(&mine("o-0")));
            let mut e = exec_with(&v, shared).await;
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-1"))), false)
                    .await,
            );
            assert!(why.contains("no instrument_usd limit"), "{why}");
            let cancel = Command::Cancel {
                cloid: mine("o-0"),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            };
            assert_eq!(
                e.handle(&from_client("acct", cancel), false).await,
                Outcome::Sent("cancelled".into())
            );
        }

        #[tokio::test]
        async fn reduce_only_is_the_accounts_and_is_sent_with_the_venues_flag() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            // +300 BTC opened by hand: 30,000 USD, above both limits.
            e.book_mut("acct")
                .account
                .insert("BTC".into(), Decimal::from(300));
            let close = from_client("acct", order(&mine("o-1"), Side::Ask, "200", "100", true));
            assert_eq!(
                e.handle(&close, false).await,
                Outcome::Sent("resting".into())
            );
            let wire = &sent(&v)[0]["action"]["orders"][0];
            assert_eq!(wire["r"], true, "the venue's reduce-only flag: {wire}");
            assert_eq!(wire["b"], false);
            assert_eq!(wire["s"], "200");
            // More than the account holds.
            let over = from_client("acct", order(&mine("o-2"), Side::Ask, "301", "100", true));
            let why = refused(e.handle(&over, false).await);
            assert!(
                why.contains("exceeds the account's position of 300"),
                "{why}"
            );
            // Flat on another coin: nothing to reduce.
            e.book_mut("acct").account.clear();
            let flat = from_client("acct", order(&mine("o-3"), Side::Ask, "1", "100", true));
            let why = refused(e.handle(&flat, false).await);
            assert!(why.contains("no position to reduce"), "{why}");
            assert_eq!(sent(&v).len(), 1);
            // An order that is not reduce-only carries no flag.
            let plain = from_client("acct", buy(&mine("o-4")));
            e.handle(&plain, false).await;
            assert_eq!(sent(&v)[1]["action"]["orders"][0]["r"], false);
        }

        #[tokio::test]
        async fn an_amendment_keeps_the_venues_reduce_only_flag() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.book_mut("acct")
                .account
                .insert("BTC".into(), Decimal::from(300));
            let amend = |reduce: bool| Command::Amend {
                cloid: mine("o-1"),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side: Side::Ask,
                price: Decimal::from(101),
                size: Decimal::from(200),
                venue_reduce_only: reduce,
            };
            assert!(matches!(
                e.handle(&from_client("acct", amend(true)), false).await,
                Outcome::Sent(_)
            ));
            let modify = &sent(&v)[0]["action"]["modifies"][0]["order"];
            assert_eq!(modify["r"], true, "{modify}");
            // Not reduce-only, it is held to the limits: 200 at 101 is 20,200 USD.
            let why = refused(e.handle(&from_client("acct", amend(false)), false).await);
            assert!(why.contains("order_usd"), "{why}");
        }

        #[tokio::test]
        async fn an_algos_order_never_carries_the_venues_flag_whatever_it_says() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            let mut command = place(&cloid(7, 1), "BTC", None);
            let Command::Place(p) = &mut command else {
                unreachable!()
            };
            p.venue_reduce_only = true;
            e.handle(&message("acct_s1", "s1", command), false).await;
            assert_eq!(sent(&v)[0]["action"]["orders"][0]["r"], false);
        }

        #[tokio::test]
        async fn a_refusals_figures_never_reach_the_report() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            // 12 at 100 is 1,200 USD against an order limit of 1,000.
            let big = from_client("acct", order(&mine("o-1"), Side::Bid, "12", "100", false));
            let why = refused(e.handle(&big, false).await);
            assert!(why.contains("1200") && why.contains("1000"), "{why}");
            let (id, outcome) = e.report.last_command.clone().unwrap();
            assert!(id.ends_with(&mine("o-1")));
            assert_eq!(outcome, Outcome::Refused(REASON_ELSEWHERE.into()));
            let text = serde_json::to_string(&e.report).unwrap();
            assert!(!text.contains("1200") && !text.contains("1000"), "{text}");
            // An algo's refusal is stated the same way.
            let tight = checks::AlgoLimits::flat(checks::Limits {
                order_usd: Decimal::from(10),
                instrument_usd: Decimal::from(1_000_000),
                gross_usd: Decimal::from(1_000_000),
            });
            e.set_limits(BTreeMap::from([("s1".to_string(), tight)]));
            let algo = message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None));
            refused(e.handle(&algo, false).await);
            let text = serde_json::to_string(&e.report).unwrap();
            assert!(!text.contains("41"), "{text}");
        }

        #[tokio::test]
        async fn a_clients_placement_teaches_its_venue_order_id() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.handle(&from_client("acct", buy(&mine("o-1"))), false)
                .await;
            let oid = v.open_on(MASTER)[0].oid.to_string();
            assert_eq!(e.take_learned(), vec![(oid, mine("o-1"))]);
            assert!(e.take_learned().is_empty(), "handed over once");
            assert_eq!(e.clients_of("acct"), vec!["mcp"]);
            assert!(e.clients_of("acct_s1").is_empty());
        }

        #[tokio::test]
        async fn a_repeated_client_order_is_answered_once() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            let m = from_client("acct", buy(&mine("o-1")));
            assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
            assert_eq!(e.handle(&m, false).await, Outcome::Repeat);
            assert_eq!(sent(&v).len(), 1, "one order reached the venue");
            // After a restart, the stream hands it again: the venue knows it.
            let mut again = exec(&v).await;
            assert_eq!(again.handle(&m, true).await, Outcome::Repeat);
            assert_eq!(sent(&v).len(), 1);
            assert_eq!(v.open_on(MASTER).len(), 1);
        }

        #[tokio::test]
        async fn untrusted_views_stop_a_clients_orders_and_never_its_cancels() {
            let v = Standin::default();
            v.rest(MASTER, Some(&mine("o-0")));
            let mut e = exec(&v).await;
            let cancel = || Command::Cancel {
                cloid: mine("o-0"),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            };
            // No position recorded since the start.
            e.report.accounts.get_mut("acct").unwrap().window_rebuilt = false;
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-1"))), false)
                    .await,
            );
            assert!(
                why.contains("has not recorded the account's positions"),
                "{why}"
            );
            e.report.accounts.get_mut("acct").unwrap().window_rebuilt = true;
            // The coin mismatched.
            e.report.accounts.get_mut("acct").unwrap().mismatched = vec!["BTC".into()];
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-2"))), false)
                    .await,
            );
            assert!(why.contains("BTC is mismatched"), "{why}");
            e.report
                .accounts
                .get_mut("acct")
                .unwrap()
                .mismatched
                .clear();
            // The ledger's history lost.
            e.book_mut("acct").untrusted = Some("the ledger states acct's fills lost".into());
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-3"))), false)
                    .await,
            );
            assert!(why.contains("cannot be trusted"), "{why}");
            assert!(sent(&v).is_empty());
            // The cancel passes them all.
            assert_eq!(
                e.handle(&from_client("acct", cancel()), false).await,
                Outcome::Sent("cancelled".into())
            );
        }

        #[tokio::test]
        async fn a_clients_cancel_all_leaves_the_desks_orders() {
            let v = Standin::default();
            v.rest(MASTER, Some(&mine("o-1")));
            v.rest(MASTER, Some(&mine("o-2")));
            let desk_limit = v.rest(MASTER, Some(DESK));
            let desk_stop = v.rest_stop(MASTER);
            let mut e = exec(&v).await;
            let all = from_client("acct", Command::CancelStrategy);
            assert_eq!(
                e.handle(&all, false).await,
                Outcome::Sent("2 cancelled".into())
            );
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![desk_limit, desk_stop]);
        }

        #[tokio::test]
        async fn a_halt_cancels_galatas_orders_refuses_new_ones_and_survives_a_restart() {
            let v = Standin::default();
            v.rest(MASTER, Some(&mine("o-1")));
            v.rest(MASTER, Some(&mine("o-2")));
            let desk_stop = v.rest_stop(MASTER);
            let mut e = exec(&v).await;
            assert_eq!(
                e.set_halt("acct", true).await,
                Some(Outcome::Sent("2 cancelled".into()))
            );
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![desk_stop], "the desk's stop still rests");
            assert!(e.report.accounts["acct"].halted);
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-3"))), false)
                    .await,
            );
            assert!(why.contains("acct is halted"), "{why}");
            // The algo account beside it is not halted.
            let algo = message("acct_s1", "s1", place(&cloid(7, 1), "BTC", None));
            assert_eq!(
                e.handle(&algo, false).await,
                Outcome::Sent("resting".into())
            );

            // A restart: the halt is read back before any order is taken, as
            // the serving loop reads it from its bucket, and the start cancel
            // still leaves the desk's stop.
            let mut again = exec(&v).await;
            again.set_halt("acct", true).await;
            again.start_cancel().await.unwrap();
            assert_eq!(v.open_on(MASTER)[0].oid, desk_stop);
            let why = refused(
                again
                    .handle(&from_client("acct", buy(&mine("o-4"))), false)
                    .await,
            );
            assert!(why.contains("acct is halted"), "{why}");
            // Resumed, orders are taken again.
            again.set_halt("acct", false).await;
            assert_eq!(
                again
                    .handle(&from_client("acct", buy(&mine("o-5"))), false)
                    .await,
                Outcome::Sent("resting".into())
            );
            assert_eq!(v.open_on(MASTER).len(), 2);
        }

        // --- 3.7: the report

        #[tokio::test]
        async fn the_report_states_each_accounts_kind_and_no_address_size_or_price() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.book_mut("acct")
                .account
                .insert("BTC".into(), Decimal::from_str("3.14159").unwrap());
            e.handle(
                &from_client(
                    "acct",
                    order(&mine("o-1"), Side::Bid, "0.777", "101.5", false),
                ),
                false,
            )
            .await;
            e.report.accounts.get_mut("acct").unwrap().mismatched = vec!["ETH".into()];
            e.deadline().await;
            e.beat();
            let report = serde_json::to_value(&e.report).unwrap();
            assert_eq!(report["accounts"]["acct"]["kind"], "shared");
            assert_eq!(report["accounts"]["acct_s1"]["kind"], "algo");
            assert_eq!(report["accounts"]["acct"]["halted"], false);
            assert_eq!(report["accounts"]["acct"]["mismatched"][0], "ETH");
            let text = report.to_string();
            assert!(
                !text.contains(&MASTER[2..]) && !text.contains(&SUB[2..]),
                "{text}"
            );
            for figure in ["3.14159", "0.777", "101.5"] {
                assert!(!text.contains(figure), "{figure} in {text}");
            }
        }
    }
}
