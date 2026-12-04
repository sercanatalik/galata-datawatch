//! **One venue's execution** (`execution-gateway`, tasks 6.5 to 6.8): each
//! command from the order stream turned into one signed request on its
//! sub-account, once; the start cancel; the venue deadline when the venue
//! allows it; the halts; the daily action cap of a unified account; and the
//! report the guard and the health judge read.
//!
//! Every request names its sub-account ([`Signer::request`]); nothing here
//! can act on the master, move funds, or name an address in what it reports.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use galata_wire::Side;
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::{Command, Message, SCHEMA, TimeInForce, checks};
use rust_decimal::Decimal;
use serde::Serialize;
use serde_json::{Value, json};

use crate::accounts::{Resolved, Wallet};
use crate::sign::{
    Action, Address, CancelByCloid, CancelOne, Grouping, Modify, Oid, OrderKind, OrderWire,
};
use crate::venue::{Signer, Venue, now_ms};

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

/// **What galata-exec states of one account** in its report: no size,
/// price, cash amount or address.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct AccountReport {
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
}

/// What galata-exec holds of one account for the checks.
#[derive(Debug, Clone, Default)]
pub struct Book {
    /// Each strategy's positions.
    pub positions: BTreeMap<String, Vec<galata_wire::exec::window::StrategyPosition>>,
    /// Every strategy's open orders.
    pub open_orders: BTreeMap<String, Vec<galata_wire::exec::window::OpenOrder>>,
    /// Why the ledger's history cannot be trusted, where it cannot.
    pub untrusted: Option<String>,
}

/// **A check a command must pass before it is signed** (`algo-pretrade-checks`):
/// `Err` with the reason refuses it.
pub type Gate = Box<dyn Fn(&Message) -> Result<(), String> + Send + Sync>;

/// **One venue's executor.**
pub struct Exec<V: Venue> {
    venue: V,
    signer: Signer,
    accounts: Resolved,
    assets: Assets,
    /// The client ids placed in this run, and found placed in an earlier one.
    executed: HashSet<String>,
    halted: BTreeSet<String>,
    /// Each strategy's algo number, from the algo records.
    numbers: BTreeMap<String, u16>,
    /// Each strategy's limits with its classes' figures, from the algo
    /// records (`add-algo-params`).
    limits: BTreeMap<String, checks::AlgoLimits>,
    /// By account: each strategy's positions, every strategy's open orders,
    /// and why the ledger's history of it cannot be trusted.
    books: BTreeMap<String, Book>,
    cap_share: f64,
    day: u64,
    gate: Option<Gate>,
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
            halted: BTreeSet::new(),
            numbers: BTreeMap::new(),
            limits: BTreeMap::new(),
            books: BTreeMap::new(),
            cap_share,
            day: now_ms() / 86_400_000,
            gate: None,
            report,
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
        let body = self.signer.request(action, sub);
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
        self.report.last_command = Some((message.message_id(), outcome.clone()));
        if let Outcome::Failed(why) = &outcome {
            self.fail(why.clone());
        }
        outcome
    }

    async fn execute(&mut self, m: &Message, redelivered: bool) -> Outcome {
        if m.schema != SCHEMA {
            return Outcome::Refused(format!("schema {} is not {SCHEMA}", m.schema));
        }
        let alias = m.alias.as_str();
        let Some(sub) = self.sub(alias) else {
            return Outcome::Refused(format!(
                "`{alias}` is not an execution account: galata-exec trades {:?} alone",
                self.accounts.0.keys().collect::<Vec<_>>()
            ));
        };
        if m.command.adds() {
            if self.halted.contains(alias) {
                return Outcome::Refused(format!("{alias} is halted: cancels alone are sent"));
            }
            if let Some(why) = self.capped(alias) {
                return Outcome::Refused(why);
            }
            // The same checks galata-markets made, against galata-exec's own
            // state: what reached the stream by mistake is still not signed
            // (`algo-pretrade-checks`).
            let view = self.view(alias, &m.strategy);
            if let Err(why) =
                checks::check_algo(&m.command, &m.strategy, self.limits.get(&m.strategy), &view)
            {
                return Outcome::Refused(why);
            }
            if let Some(gate) = &self.gate
                && let Err(why) = gate(m)
            {
                return Outcome::Refused(why);
            }
        }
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
                    // Reduce-only is the strategy's, checked before; never
                    // the venue's, which nets every strategy (`algo-pretrade-checks`).
                    r: false,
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
                self.answered(alias, &action).await
            }
            Command::Amend {
                cloid,
                ticker,
                dex,
                side,
                price,
                size,
            } => {
                let coin = Assets::coin(ticker.as_str(), dex.as_deref());
                let Some((asset, _)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let action = Action::BatchModify {
                    modifies: vec![Modify {
                        oid: Oid::Cloid(cloid.clone()),
                        order: OrderWire {
                            a: asset,
                            b: *side == Side::Bid,
                            p: wire(*price),
                            s: wire(*size),
                            r: false,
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
                let Some(number) = self.numbers.get(&m.strategy).copied() else {
                    return Outcome::Refused(format!(
                        "no algo record holds {}: nothing of it to cancel",
                        m.strategy
                    ));
                };
                self.cancel_open(alias, |cloid| {
                    cloid
                        .and_then(AlgoId::decode)
                        .is_some_and(|id| id.number == number)
                })
                .await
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
    /// account cancelled, and asked again until none is open. Nothing new is
    /// sent before this returns `Ok`.
    pub async fn start_cancel(&mut self) -> Result<(), String> {
        let aliases: Vec<String> = self.accounts.0.keys().cloned().collect();
        for alias in aliases {
            let sub = self.sub(&alias).expect("listed");
            let mut clean = false;
            for _ in 0..5 {
                let open = self.open_on(sub).await?;
                if open.is_empty() {
                    clean = true;
                    break;
                }
                if let Outcome::Failed(why) | Outcome::VenueRefused(why) =
                    self.cancel_open(&alias, |_| true).await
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

    /// **Ask for, or renew, the venue deadline** on each account. A refusal
    /// is stated in the report and does not stop trading.
    pub async fn deadline(&mut self) {
        let aliases: Vec<String> = self.accounts.0.keys().cloned().collect();
        for alias in aliases {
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
    /// order on the account and refuses new ones until resumed.
    pub async fn set_halt(&mut self, alias: &str, halted: bool) -> Option<Outcome> {
        self.sub(alias)?;
        self.account(alias).halted = halted;
        if halted {
            let first = self.halted.insert(alias.to_string());
            if first {
                return Some(self.cancel_open(alias, |_| true).await);
            }
        } else {
            self.halted.remove(alias);
        }
        None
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
            "main_s1".to_string(),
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
        e.report.accounts.get_mut("main_s1").unwrap().window_rebuilt = true;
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
        })
    }

    #[tokio::test]
    async fn a_placement_is_signed_on_its_sub_account_once_and_never_reduce_only() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let m = message("main_s1", "s1", place(&cloid(7, 1), "BTC", None));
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

    #[tokio::test]
    async fn a_redelivered_placement_the_venue_knows_is_a_repeat() {
        let v = Standin::default();
        let c = cloid(7, 2);
        v.rest(SUB, Some(&c));
        let mut e = exec(&v).await;
        let m = message("main_s1", "s1", place(&c, "BTC", None));
        assert_eq!(e.handle(&m, true).await, Outcome::Repeat);
        assert!(v.with(|s| s.sent.is_empty()));
    }

    #[tokio::test]
    async fn the_master_or_any_undeclared_account_is_refused_unsigned() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let m = message("main", "s1", place(&cloid(7, 3), "BTC", None));
        let Outcome::Refused(why) = e.handle(&m, false).await else {
            panic!("not refused")
        };
        assert!(why.contains("`main` is not an execution account"), "{why}");
        assert!(v.with(|s| s.sent.is_empty()));
    }

    #[tokio::test]
    async fn a_dex_instrument_takes_its_dex_asset_number() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        let m = message("main_s1", "s1", place(&cloid(7, 4), "XYZ100", Some("xyz")));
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
        assert!(e.report.accounts["main_s1"].started_clean);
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
        e.set_halt("main_s1", true).await;
        assert!(v.open_on(SUB).is_empty(), "the halt, on both dexes");
    }

    #[tokio::test]
    async fn a_halt_cancels_all_refuses_new_orders_and_still_sends_cancels() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.handle(
            &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        e.handle(
            &message("main_s1", "s2", place(&cloid(8, 1), "BTC", None)),
            false,
        )
        .await;
        e.set_halt("main_s1", true).await;
        assert!(v.open_on(SUB).is_empty(), "every order cancelled");
        let refused = e
            .handle(
                &message("main_s1", "s1", place(&cloid(7, 2), "BTC", None)),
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
        e.handle(&message("main_s1", "s1", cancel), false).await;
        assert_eq!(
            v.with(|s| s.sent.len()),
            sent_before + 1,
            "a cancel is sent"
        );
        e.set_halt("main_s1", false).await;
        assert_eq!(
            e.handle(
                &message("main_s1", "s1", place(&cloid(7, 3), "BTC", None)),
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
            e.handle(&message("main_s1", strategy, place(&c, "BTC", None)), false)
                .await;
        }
        let outcome = e
            .handle(&message("main_s1", "s1", Command::CancelStrategy), false)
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
        let a = &e.report.accounts["main_s1"];
        assert!(
            a.deadline_refused
                .as_deref()
                .unwrap()
                .contains("enough volume")
        );
        assert!(!e.deadline_set());
        assert_eq!(
            e.handle(
                &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false
            )
            .await,
            Outcome::Sent("resting".into())
        );
        v.with(|s| s.deadline_refused = false);
        e.deadline().await;
        assert!(e.deadline_set());
        assert_eq!(e.report.accounts["main_s1"].deadline_refused, None);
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
        assert_eq!(margins["main_s1"], Decimal::from(10_000));
        assert_eq!(e.report.accounts["main_s1"].daily_cap, Some(50_000));
        e.report.accounts.get_mut("main_s1").unwrap().actions_today = 45_000;
        let refused = e
            .handle(
                &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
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
        let outcome = e.handle(&message("main_s1", "s1", cancel), false).await;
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
                &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
                false,
            )
            .await;
        assert!(
            matches!(outcome, Outcome::Refused(ref w) if w.contains("order_usd")),
            "{outcome:?}"
        );
        e.book_mut("main_s1").untrusted =
            Some("the ledger's stream of main_s1 is not connected".into());
        let outcome = e
            .handle(
                &message("main_s1", "s2", place(&cloid(8, 1), "BTC", None)),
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
                &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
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
                &message("main_s1", "s1", place(&cloid(7, 2), "BTC", None)),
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
                &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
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
            &message("main_s1", "s1", place(&cloid(7, 1), "BTC", None)),
            false,
        )
        .await;
        e.beat();
        let text = serde_json::to_string(&e.report).unwrap();
        assert!(!text.contains(&SUB[2..]), "{text}");
        assert!(!text.contains("41000") && !text.contains("0.001"), "{text}");
    }
}
