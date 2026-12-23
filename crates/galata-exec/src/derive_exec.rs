//! **galata-exec's executor on Derive** (`add-derive-algo-execution`, task
//! 7.8): each command from the order stream turned into one request on its
//! subaccount, once, through the same admission as Hyperliquid's
//! ([`admit`]), then Derive's own checks before signing.
//!
//! ```text
//!   command --> the option's and underlying's pricing, from the venue's ticker
//!           --> admit: schema, account, halt, the algo's limits and greeks,
//!               fresh pricing, the gate                      (as on Hyperliquid)
//!           --> the session key's last check, the instrument's risk
//!               universe, the currency's MMP                 (Derive's own)
//!           --> signed for the declared lifetime, sent as an MMP order
//! ```
//!
//! The start cancel and a halt send the venue's `cancel_all` for the
//! subaccount: a Derive subaccount is an algo account, never shared. A
//! placement the stream hands again is asked of the venue by its label, in
//! its open orders and its history, before it is sent.
//!
//! Nothing here sets MMP, signs anything but a trade-module order, or names
//! a subaccount id or address in what it reports.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::str::FromStr;
use std::sync::Arc;

use galata_wire::Side;
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::checks::{self, Greeks, underlying};
use galata_wire::exec::window::OpenOrder;
use galata_wire::exec::{Command, Message, Place, TimeInForce};
use galata_wire::shared::Shared;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::derive::{DeriveVenue, KeyGate, Subaccounts, Universes};
use crate::derive_mmp::MmpGate;
use crate::derive_order::{self, Signer, Terms};
use crate::derive_renew::Lifetimes;
use crate::derive_sign::{Address, TradeOrder, parse_address};
use crate::exec::{AccountReport, Admits, Book, Gate, Outcome, Report, admit};
use crate::venue::VenueError;

/// **An instrument as an order is signed for it**: its asset and sub id,
/// and its fee rates.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Instrument {
    /// The venue's name.
    pub name: String,
    /// Its base asset contract.
    pub asset: Address,
    /// Its sub id.
    pub sub_id: u128,
    /// Its fees, as `public/get_instrument` states them.
    pub fees: Fees,
}

/// **An instrument's fee rates**, as the venue states them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fees {
    /// The taker's rate, of notional.
    pub taker_rate: Decimal,
    /// The maker's rate, of notional.
    pub maker_rate: Decimal,
    /// The taker's base fee per order, USDC.
    pub base_fee: Decimal,
}

/// How far above the venue's own rule `max_fee` is set: the matching engine
/// adds buffers of its own before it accepts one, and a cap set too low
/// cancels the order (`signed_max_fee_too_low`). A higher cap never costs
/// more: the fee charged is the schedule's.
pub const FEE_HEADROOM: u32 = 2;

/// **The most fee an order may pay**, per contract, in USDC, by Derive's rule
/// (docs.derive.xyz, "Trading fees", read 2026-12-10):
///
/// ```text
///   resting   max_fee > 2 x max(taker, maker) x max(limit price, index)
///   crossing  + base_fee / amount
/// ```
///
/// galata-exec pays no builder fee. The base fee is counted for every order,
/// since a cap only caps; the sum is raised by [`FEE_HEADROOM`] and rounded
/// up to a cent. With no index known the limit price is the notional's.
pub fn max_fee(
    fees: &Fees,
    limit_price: Decimal,
    amount: Decimal,
    index: Option<Decimal>,
) -> Decimal {
    let notional_price = index.map_or(limit_price, |i| i.max(limit_price));
    let rate = fees.taker_rate.max(fees.maker_rate);
    let base = if amount > Decimal::ZERO {
        fees.base_fee / amount
    } else {
        fees.base_fee
    };
    let rule = Decimal::from(2) * rate * notional_price + base;
    (rule * Decimal::from(FEE_HEADROOM))
        .round_dp_with_strategy(2, rust_decimal::RoundingStrategy::AwayFromZero)
}

/// A clock, in ms.
pub type Clock = Box<dyn Fn() -> u64 + Send + Sync>;

/// **galata-exec on Derive.**
pub struct DeriveExec<V: DeriveVenue> {
    venue: V,
    signer: Signer,
    subaccounts: Subaccounts,
    universes: Universes,
    key: Arc<KeyGate>,
    mmp: Arc<MmpGate>,
    /// Every algo order resting, and when each is renewed.
    pub lifetimes: Lifetimes,
    clock: Clock,
    instruments: BTreeMap<String, Instrument>,
    executed: HashSet<String>,
    halted: BTreeSet<String>,
    numbers: BTreeMap<String, u16>,
    limits: BTreeMap<String, checks::AlgoLimits>,
    books: BTreeMap<String, Book>,
    gate: Option<Gate>,
    shared: Shared,
    /// The venue's newest pricing of each option asked about, and each
    /// underlying's index, with when.
    pricing: BTreeMap<String, Greeks>,
    marks: BTreeMap<String, (Decimal, i64)>,
    learned: Vec<(String, String)>,
    pub(crate) sessions: BTreeMap<String, crate::live_checkpoint::Session>,
    /// Withdrawals given up with a blocked account, to tell their strategies.
    pub(crate) released: Vec<crate::live_checkpoint::Released>,
    /// What it reports.
    pub report: Report,
}

/// The venue's word on a request it refused, or a failure to hear it.
fn outcome_of(e: VenueError) -> Outcome {
    // Derive answers a refusal with its code; anything else never reached
    // an answer.
    if e.why.starts_with("code ") {
        Outcome::VenueRefused(e.to_string())
    } else {
        Outcome::Failed(e.to_string())
    }
}

fn time_in_force(t: TimeInForce) -> &'static str {
    match t {
        TimeInForce::Gtc => "gtc",
        TimeInForce::Ioc => "ioc",
        TimeInForce::Alo => "post_only",
    }
}

fn decimal(v: &Value) -> Option<Decimal> {
    match v {
        Value::String(s) => Decimal::from_str(s).ok(),
        Value::Number(n) => Decimal::from_str(&n.to_string()).ok(),
        _ => None,
    }
}

impl<V: DeriveVenue> DeriveExec<V> {
    /// An executor of `subaccounts`, which the start's checks passed: the
    /// key's, the universes' and MMP's.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        venue: V,
        signer: Signer,
        subaccounts: Subaccounts,
        universes: Universes,
        key: Arc<KeyGate>,
        mmp: Arc<MmpGate>,
        lifetime_secs: u64,
    ) -> DeriveExec<V> {
        let report = Report {
            venue: "derive-xyz".into(),
            accounts: subaccounts
                .0
                .keys()
                .map(|a| {
                    let account = AccountReport {
                        universe: universes.of(a).map(str::to_string),
                        ..AccountReport::default()
                    };
                    (a.clone(), account)
                })
                .collect(),
            order_lifetime_secs: Some(lifetime_secs),
            ..Report::default()
        };
        DeriveExec {
            venue,
            signer,
            subaccounts,
            universes,
            key,
            mmp,
            lifetimes: Lifetimes::new(lifetime_secs),
            clock: Box::new(crate::venue::now_ms),
            instruments: BTreeMap::new(),
            executed: HashSet::new(),
            halted: BTreeSet::new(),
            numbers: BTreeMap::new(),
            limits: BTreeMap::new(),
            books: BTreeMap::new(),
            gate: None,
            shared: Shared::default(),
            pricing: BTreeMap::new(),
            marks: BTreeMap::new(),
            learned: Vec::new(),
            sessions: BTreeMap::new(),
            released: Vec::new(),
            report,
        }
    }

    /// Run on `clock` in place of the wall's.
    pub fn with_clock(mut self, clock: Clock) -> DeriveExec<V> {
        self.clock = clock;
        self
    }

    fn now(&self) -> u64 {
        (self.clock)()
    }

    /// Each strategy's algo number, as the records now state them.
    pub fn set_numbers(&mut self, numbers: BTreeMap<String, u16>) {
        self.numbers = numbers;
    }

    /// Each strategy's limits, as the records now state them.
    pub fn set_limits(&mut self, limits: BTreeMap<String, checks::AlgoLimits>) {
        self.limits = limits;
    }

    /// The checks every placement and amendment passes before signing.
    pub fn set_gate(&mut self, gate: Gate) {
        self.gate = Some(gate);
    }

    /// The venue it trades on.
    pub fn venue(&self) -> &V {
        &self.venue
    }

    /// The subaccounts it trades, by alias.
    pub fn subaccounts(&self) -> &Subaccounts {
        &self.subaccounts
    }

    /// Each strategy's algo number, as last set.
    pub fn numbers(&self) -> &BTreeMap<String, u16> {
        &self.numbers
    }

    /// Who halted `alias` and when, as the halt states it.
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
        self.report.heartbeat_ms = self.now();
    }

    /// **Bring the report up to date** (`derive-execution`, "galata-exec on
    /// Derive reports its state"): the key's standing and any refusal, each
    /// traded currency's MMP, and the last lapsed order. Nothing it writes
    /// holds a size, a price, an id or a key.
    pub fn refresh_report(&mut self) {
        let (standing, refusal, _) = self.key.report();
        self.report.key_expiry_ms = standing.and_then(|s| s.expiry_ms);
        self.report.key_days_left = standing.and_then(|s| s.days_left);
        self.report.key_warn = standing.is_some_and(|s| s.warn);
        self.report.key_refused = refusal.map(|r| r.to_string());
        let (states, _) = self.mmp.report();
        for (alias, of) in states {
            self.account(&alias).mmp = of
                .into_iter()
                .map(|(currency, state)| {
                    let word = match state {
                        crate::derive_mmp::Mmp::Set => "set",
                        crate::derive_mmp::Mmp::Frozen => "frozen",
                        crate::derive_mmp::Mmp::Unset => "unset",
                    };
                    (currency, word.to_string())
                })
                .collect();
        }
        if let Some(gone) = self.lifetimes.last_lapse().cloned() {
            self.account(&gone.alias).last_lapse = Some(crate::exec::Lapsed {
                label: gone.label,
                instrument: gone.instrument,
                at_ms: gone.at_ms,
                why: gone.refused,
            });
        }
    }

    /// **Renew `label`** at `now_ms`, as the pacer lets it go.
    pub async fn renew(
        &mut self,
        label: &str,
        now_ms: u64,
    ) -> Option<crate::derive_renew::Renewal> {
        use crate::adapter::LiveAdapter;
        use crate::derive_renew::Renewal;
        let resting = self.lifetimes.resting().get(label)?.clone();
        let alias = &resting.alias;
        let refused = |why: &str| Renewal::Refused {
            label: label.to_owned(),
            why: why.into(),
        };
        if self.recovery_blocked(alias) {
            let why = "account checkpoint requires reconciliation";
            self.lifetimes.refuse(label, why);
            return Some(refused(why));
        }
        // A cancellation owns this label until explicit terminal evidence.
        // A queued replacement must never extend its lifetime.
        if self
            .sessions
            .get(alias)
            .and_then(|s| s.state.managed.as_ref())
            .and_then(|policy| policy.attempts(label))
            .is_some()
        {
            let why = "withdrawal outstanding";
            self.lifetimes.refuse(label, why);
            return Some(refused(why));
        }
        if !self.sessions.contains_key(alias) {
            return crate::derive_renew::renew_one(
                &self.venue,
                &self.signer,
                &mut self.lifetimes,
                label,
                now_ms,
            )
            .await;
        }
        if self.report.accounts.get(alias).is_none_or(|a| a.halted)
            || self
                .before_signing(alias, &resting.terms.instrument)
                .await
                .is_err()
        {
            let why = "renewal admission failed";
            self.lifetimes.refuse(label, why);
            return Some(refused(why));
        }
        if let Err(why) = self
            .sessions
            .get_mut(alias)?
            .begin_renewal(label, &resting.order_id, now_ms)
            .await
        {
            self.block(alias, why);
            self.lifetimes.refuse(label, why);
            return Some(refused(why));
        }
        let signed_at = self.now().max(now_ms);
        let result = crate::derive_renew::renew_checked(
            &self.venue,
            &self.signer,
            &mut self.lifetimes,
            label,
            signed_at,
        )
        .await;
        let confirmed = match &result {
            Some(Renewal::Renewed { old, new, .. }) => {
                self.sessions
                    .get_mut(alias)?
                    .confirm_renewal(label, old, new, now_ms)
                    .await
            }
            _ => Err("renewal outcome requires reconciliation"),
        };
        if let Err(why) = confirmed {
            self.block(alias, why);
            self.lifetimes.refuse(label, why);
        }
        result
    }

    /// What galata-exec holds of `alias` for the checks.
    pub fn book_mut(&mut self, alias: &str) -> &mut Book {
        self.books.entry(alias.to_string()).or_default()
    }

    /// **The venue's order id of each order placed since last asked**, with
    /// its label: what tells a later fill whose it is.
    pub fn take_learned(&mut self) -> Vec<(String, String)> {
        std::mem::take(&mut self.learned)
    }

    fn account(&mut self, alias: &str) -> &mut AccountReport {
        self.report.accounts.entry(alias.to_string()).or_default()
    }

    fn sub(&self, alias: &str) -> Option<u64> {
        self.subaccounts.0.get(alias).copied()
    }

    /// **Execute one command**, once. `redelivered` says the stream handed it
    /// before, so it may have been sent: the venue is asked first.
    pub async fn handle(&mut self, message: &Message, redelivered: bool) -> Outcome {
        let outcome = self.execute(message, redelivered).await;
        self.report.last_command = Some((message.message_id(), outcome.stated()));
        if let Outcome::Failed(why) = &outcome {
            self.report.last_failure = Some((self.now(), why.clone()));
        }
        outcome
    }

    async fn execute(&mut self, m: &Message, redelivered: bool) -> Outcome {
        if m.command.adds() {
            self.price(m).await;
        }
        if let Err(refused) = admit(self, m) {
            return refused;
        }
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
                let instrument = p.ticker.as_str();
                if let Err(why) = self.before_signing(alias, instrument).await {
                    return Outcome::Refused(why);
                }
                let terms = match self.terms(sub, p).await {
                    Ok(terms) => terms,
                    Err(refused) => return refused,
                };
                let now = self.now();
                let request = match self.signer.sign(&terms, now, self.lifetimes.expiry(now)) {
                    Ok(request) => request,
                    Err(e) => return Outcome::Refused(e.to_string()),
                };
                self.executed.insert(p.cloid.clone());
                match derive_order::send(&self.venue, &request).await {
                    Err(e) => outcome_of(e),
                    Ok(order) => {
                        let status = order["order_status"].as_str().unwrap_or("accepted");
                        if let Some(id) = order["order_id"].as_str() {
                            self.learned.push((id.to_string(), p.cloid.clone()));
                            if status == "open" {
                                self.lifetimes.rests(alias, &request, id, now);
                            }
                        }
                        Outcome::Sent(match status {
                            "open" => "resting".into(),
                            other => other.to_string(),
                        })
                    }
                }
            }
            Command::Amend {
                cloid,
                ticker,
                side,
                price,
                size,
                ..
            } => {
                if let Err(why) = self.before_signing(alias, ticker.as_str()).await {
                    return Outcome::Refused(why);
                }
                let Some(resting) = self.lifetimes.resting().get(cloid).cloned() else {
                    return Outcome::Refused(format!("{cloid} is not resting: nothing to amend"));
                };
                let mut terms = resting.terms.clone();
                terms.order.is_bid = *side == Side::Bid;
                terms.order.limit_price = *price;
                terms.order.amount = *size;
                let now = self.now();
                let request = match self.signer.sign(&terms, now, self.lifetimes.expiry(now)) {
                    Ok(request) => request,
                    Err(e) => return Outcome::Refused(e.to_string()),
                };
                match derive_order::renew(&self.venue, &resting.order_id, &request).await {
                    Err(e) => outcome_of(e),
                    Ok(order) => {
                        if let Some(id) = order["order_id"].as_str() {
                            self.learned.push((id.to_string(), cloid.clone()));
                            self.lifetimes.rests(alias, &request, id, now);
                        }
                        Outcome::Sent("amended".into())
                    }
                }
            }
            Command::Cancel { cloid, .. } => {
                self.cancel_where(sub, |label| label == Some(cloid.as_str()))
                    .await
            }
            // No trigger is taken on Derive (`protective-orders`, non-goals), so
            // there is no protective order here to ask for.
            Command::CancelStrategyProtective => {
                Outcome::Refused("protective orders are not taken on Derive".into())
            }
            // No TWAP is taken on Derive (`twap-orders`): the venue runs none.
            Command::PlaceTwap(_) | Command::CancelTwap { .. } => {
                Outcome::Refused("TWAP orders are not taken on Derive".into())
            }
            // An owner's action is a shared account's, and a Derive
            // subaccount is never shared (`add-telegram-app`, design D7).
            Command::AmendOid { .. } | Command::CancelOid { .. } => Outcome::Refused(
                "an order named by the venue's id is acted on on a shared account alone, \
                 and no Derive subaccount is shared"
                    .into(),
            ),
            Command::CancelStrategy => {
                let Some(number) = self.numbers.get(&m.strategy).copied() else {
                    return Outcome::Refused(format!(
                        "no algo record holds {}: nothing of it to cancel",
                        m.strategy
                    ));
                };
                self.cancel_where(sub, |label| {
                    label
                        .and_then(AlgoId::decode)
                        .is_some_and(|id| id.number == number)
                })
                .await
            }
        }
    }

    /// **Derive's own checks before signing**, after the ones every venue
    /// makes: the session key's last check, the instrument's risk universe
    /// (an order outside it is never valid there), and the currency's MMP.
    async fn before_signing(&self, alias: &str, instrument: &str) -> Result<(), String> {
        self.key.new_order(self.now()).map_err(|e| e.to_string())?;
        self.universes
            .admit(&self.venue, alias, instrument)
            .await
            .map_err(|e| e.to_string())?;
        self.mmp
            .new_order(alias, instrument)
            .map_err(|e| e.to_string())
    }

    /// **The venue's pricing for a command's checks**: its instrument's and
    /// the strategy's options', and their underlyings' index, from the
    /// venue's ticker. What cannot be read is left out, and the checks then
    /// refuse an option for want of it.
    async fn price(&mut self, m: &Message) {
        let mut names: BTreeSet<String> = BTreeSet::new();
        if let Some(t) = match &m.command {
            Command::Place(p) => Some(p.ticker.as_str().to_string()),
            Command::Amend { ticker, .. } => Some(ticker.as_str().to_string()),
            _ => None,
        } {
            names.insert(t);
        }
        if let Some(book) = self.books.get(m.alias.as_str())
            && let Some(held) = book.positions.get(&m.strategy)
        {
            names.extend(
                held.iter()
                    .filter(|p| checks::option_underlying(&p.coin).is_some())
                    .map(|p| p.coin.clone()),
            );
        }
        for name in names {
            let Ok(t) = self
                .venue
                .public("public/get_ticker", json!({ "instrument_name": name }))
                .await
            else {
                continue;
            };
            let at_micros = t["t"]
                .as_i64()
                .or_else(|| t["timestamp"].as_i64())
                .unwrap_or(0)
                .saturating_mul(1000);
            if let (Some(u), Some(index)) = (underlying(&name), decimal(&t["I"])) {
                self.marks.insert(u.to_string(), (index, at_micros));
            }
            let p = &t["option_pricing"];
            if let (Some(delta), Some(gamma), Some(vega)) =
                (decimal(&p["d"]), decimal(&p["g"]), decimal(&p["v"]))
            {
                self.pricing.insert(
                    name,
                    Greeks {
                        delta,
                        gamma,
                        vega,
                        at_micros,
                    },
                );
            }
        }
    }

    /// **The terms of a placement**: the instrument's asset and sub id, its
    /// price and amount, and the fee rule's most ([`max_fee`]) at the index
    /// read for the checks.
    async fn terms(&mut self, sub: u64, p: &Place) -> Result<Terms, Outcome> {
        let name = p.ticker.as_str();
        let instrument = match self.instruments.get(name) {
            Some(i) => i.clone(),
            None => {
                let answer = self
                    .venue
                    .public("public/get_instrument", json!({ "instrument_name": name }))
                    .await
                    .map_err(|e| Outcome::Refused(format!("the venue lists no {name}: {e}")))?;
                let asset = answer["base_asset_address"]
                    .as_str()
                    .and_then(parse_address)
                    .ok_or_else(|| {
                        Outcome::Refused(format!("the venue states no asset for {name}"))
                    })?;
                let sub_id = answer["base_asset_sub_id"]
                    .as_str()
                    .and_then(|s| s.parse::<u128>().ok())
                    .ok_or_else(|| {
                        Outcome::Refused(format!("the venue states no sub id for {name}"))
                    })?;
                let rate = |field: &str| {
                    decimal(&answer[field]).ok_or_else(|| {
                        Outcome::Refused(format!("the venue states no {field} for {name}"))
                    })
                };
                let i = Instrument {
                    name: name.to_string(),
                    asset,
                    sub_id,
                    fees: Fees {
                        taker_rate: rate("taker_fee_rate")?,
                        maker_rate: rate("maker_fee_rate")?,
                        base_fee: rate("base_fee")?,
                    },
                };
                self.instruments.insert(name.to_string(), i.clone());
                i
            }
        };
        Ok(Terms {
            subaccount_id: sub,
            instrument: name.to_string(),
            order: TradeOrder {
                asset: instrument.asset,
                sub_id: instrument.sub_id,
                limit_price: p.price,
                amount: p.size,
                max_fee: max_fee(
                    &instrument.fees,
                    p.price,
                    p.size,
                    underlying(name)
                        .and_then(|u| self.marks.get(u))
                        .map(|(i, _)| *i),
                ),
                recipient_id: sub,
                is_bid: p.side == Side::Bid,
            },
            time_in_force: time_in_force(p.time_in_force),
            label: p.cloid.clone(),
        })
    }

    /// Whether the venue knows an order by its label: open, or in its
    /// history (which keeps no cancelled or expired MMP order).
    async fn known(&self, sub: u64, label: &str) -> bool {
        for method in ["private/get_open_orders", "private/get_order_history"] {
            if let Ok(answer) = self
                .venue
                .private(method, json!({ "subaccount_id": sub }))
                .await
                && answer["orders"]
                    .as_array()
                    .is_some_and(|o| o.iter().any(|o| o["label"] == label))
            {
                return true;
            }
        }
        false
    }

    async fn open_on(&self, sub: u64) -> Result<Vec<Value>, String> {
        let answer = self
            .venue
            .private("private/get_open_orders", json!({ "subaccount_id": sub }))
            .await
            .map_err(|e| e.to_string())?;
        Ok(answer["orders"].as_array().cloned().unwrap_or_default())
    }

    /// **Cancel each open order on the subaccount whose label `which` picks**; how
    /// many, as the venue answered.
    async fn cancel_where(&mut self, sub: u64, which: impl Fn(Option<&str>) -> bool) -> Outcome {
        let open = match self.open_on(sub).await {
            Ok(open) => open,
            Err(e) => return Outcome::Failed(e),
        };
        let mut n = 0;
        for o in open.iter().filter(|o| which(o["label"].as_str())) {
            let sent = self
                .venue
                .private(
                    "private/cancel",
                    json!({
                        "subaccount_id": sub,
                        "instrument_name": o["instrument_name"],
                        "order_id": o["order_id"],
                    }),
                )
                .await;
            match sent {
                Ok(_) => {
                    n += 1;
                    if let Some(label) = o["label"].as_str() {
                        self.lifetimes.release(label);
                    }
                }
                Err(e) => return outcome_of(e),
            }
        }
        if n == 0 {
            Outcome::Sent("nothing open to cancel".into())
        } else {
            Outcome::Sent(format!("{n} cancelled"))
        }
    }

    /// The venue's `cancel_all` on `alias`'s subaccount; every order kept
    /// there released.
    async fn cancel_all(&mut self, alias: &str) -> Outcome {
        let Some(sub) = self.sub(alias) else {
            return Outcome::Refused(format!("`{alias}` is not an execution account"));
        };
        match self
            .venue
            .private("private/cancel_all", json!({ "subaccount_id": sub }))
            .await
        {
            Err(e) => outcome_of(e),
            Ok(_) => {
                let kept: Vec<String> = self
                    .lifetimes
                    .resting()
                    .iter()
                    .filter(|(_, r)| r.alias == alias)
                    .map(|(label, _)| label.clone())
                    .collect();
                for label in kept {
                    self.lifetimes.release(&label);
                }
                Outcome::Sent("cancelled all".into())
            }
        }
    }

    /// **The start cancel** (`execution-gateway`): every open order on every
    /// subaccount cancelled, asked again until none is open. Nothing new is
    /// sent before this returns `Ok`.
    pub async fn start_cancel(&mut self) -> Result<(), String> {
        let aliases: Vec<String> = self.subaccounts.0.keys().cloned().collect();
        for alias in aliases {
            let sub = self.sub(&alias).ok_or("listed")?;
            let mut clean = false;
            for _ in 0..5 {
                if self.open_on(sub).await?.is_empty() {
                    clean = true;
                    break;
                }
                if let Outcome::Failed(why) | Outcome::VenueRefused(why) =
                    self.cancel_all(&alias).await
                {
                    self.report.last_failure = Some((self.now(), why));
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

    /// **A halt or a resume** (`execution-gateway`): a halt cancels every
    /// open order on the subaccount and refuses new ones until resumed.
    pub async fn set_halt(&mut self, alias: &str, halted: bool) -> Option<Outcome> {
        self.sub(alias)?;
        self.account(alias).halted = halted;
        if halted {
            if self.halted.insert(alias.to_string()) {
                return Some(self.cancel_all(alias).await);
            }
        } else {
            self.halted.remove(alias);
        }
        None
    }

    /// The view a command of `strategy` on `alias` is checked against: the
    /// window's, with the venue's pricing.
    pub fn view(&self, alias: &str, strategy: &str) -> checks::View {
        let book = self.books.get(alias);
        let account = self.report.accounts.get(alias);
        let open_orders: BTreeMap<String, Vec<OpenOrder>> =
            book.map(|b| b.open_orders.clone()).unwrap_or_default();
        checks::View {
            positions: book
                .and_then(|b| b.positions.get(strategy).cloned())
                .unwrap_or_default(),
            open_orders,
            mismatched: account.map(|a| a.mismatched.clone()).unwrap_or_default(),
            rebuilt: account.is_some_and(|a| a.window_rebuilt),
            untrusted: book.and_then(|b| b.untrusted.clone()),
            pricing: self.pricing.clone(),
            marks: self.marks.clone(),
            now_micros: i64::try_from(self.now())
                .unwrap_or(i64::MAX)
                .saturating_mul(1000),
        }
    }
}

impl<V: DeriveVenue> Admits for DeriveExec<V> {
    fn declared(&self) -> Vec<String> {
        self.subaccounts.0.keys().cloned().collect()
    }
    fn shared_accounts(&self) -> &Shared {
        &self.shared
    }
    fn is_halted(&self, alias: &str) -> bool {
        self.halted.contains(alias)
    }
    fn capped_now(&self, _alias: &str) -> Option<String> {
        // Derive has no daily action cap; its budget is paced (`derive_pace`).
        None
    }
    fn algo_view(&self, alias: &str, strategy: &str) -> checks::View {
        self.view(alias, strategy)
    }
    fn shared_view(&self, _alias: &str, _client: &str) -> checks::ClientView {
        checks::ClientView::default()
    }
    fn algo_limits(&self, strategy: &str) -> Option<&checks::AlgoLimits> {
        self.limits.get(strategy)
    }
    fn gate_of(&self) -> Option<&Gate> {
        self.gate.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    /// ETH-PERP's rates as the venue states them.
    fn perp() -> Fees {
        Fees {
            taker_rate: d("0.0003"),
            maker_rate: d("0.0001"),
            base_fee: d("0.01"),
        }
    }

    #[test]
    fn max_fee_is_derives_rule_at_the_greater_of_limit_and_index_with_headroom() {
        // 2 x 0.0003 x 3000 + 0.01 / 0.1 = 1.9; doubled.
        assert_eq!(
            max_fee(&perp(), d("2000"), d("0.1"), Some(d("3000"))),
            d("3.8")
        );
        // A sell above the index: the limit is the notional's.
        assert_eq!(
            max_fee(&perp(), d("3500"), d("0.1"), Some(d("3000"))),
            d("4.4")
        );
        // No index read: the limit price.
        assert_eq!(max_fee(&perp(), d("2000"), d("0.1"), None), d("2.6"));
    }

    #[test]
    fn an_options_max_fee_is_on_the_index_and_carries_its_base_fee() {
        let option = Fees {
            taker_rate: d("0.0003"),
            maker_rate: d("0.0001"),
            base_fee: d("0.5"),
        };
        // 2 x 0.0003 x 3000 + 0.5 / 1 = 2.3; doubled. The premium of 50 is
        // not the notional.
        assert_eq!(max_fee(&option, d("50"), d("1"), Some(d("3000"))), d("4.6"));
        // Rounded up to a cent, never down: (1.8006 + 0.1667) x 2 = 3.9345.
        assert_eq!(
            max_fee(&option, d("50"), d("3"), Some(d("3001"))),
            d("3.94")
        );
    }
}
