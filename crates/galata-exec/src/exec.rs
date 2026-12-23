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
use galata_wire::exec::{Command, Message, OWNER_CLIENTS, Place, TimeInForce, TriggerKind, checks};
use galata_wire::shared::Shared;
use rust_decimal::{Decimal, RoundingStrategy};
use serde::Serialize;
use serde_json::{Value, json};

use crate::accounts::{Resolved, Wallet};
use crate::sign::{
    Action, Address, CancelByCloid, CancelOne, Grouping, Modify, Oid, OrderKind, OrderWire, Tpsl,
    Trigger, TwapWire,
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

pub use galata_exec_core::schedule::{TWAP_GRACE_MS, TWAP_RECORD_LIVE_MS, Twap};

/// **Which running TWAPs a halt or the guard cancels on a shared account**
/// (`twap-orders`, "The safety paths treat a recorded TWAP as galata's";
/// design D5), by TWAP id with its coin:
///
/// | the venue's running TWAPs | galata's record | cancelled |
/// |---|---|---|
/// | read | read | the running ones the record holds |
/// | read | unreadable | every running one |
/// | not read | read | every one the record holds still young enough to run |
/// | not read | unreadable | none: nothing tells them apart, or finds them |
///
/// No read of the venue's running TWAPs is known yet (design, Risks; task
/// 1.1), so the guard and a halt pass `None` for it today. The last case is
/// returned as `Err`, for the caller to say loudly.
pub fn twaps_to_cancel(
    running: Option<&BTreeMap<u64, String>>,
    recorded: Option<&BTreeMap<u64, String>>,
) -> Result<BTreeMap<u64, String>, String> {
    match (running, recorded) {
        (Some(running), Some(recorded)) => Ok(running
            .iter()
            .filter(|(id, _)| recorded.contains_key(id))
            .map(|(id, coin)| (*id, coin.clone()))
            .collect()),
        (Some(running), None) => Ok(running.clone()),
        (None, Some(recorded)) => Ok(recorded.clone()),
        (None, None) => Err(
            "galata's TWAP record could not be read, and no read of the venue's running \
             TWAPs is known: a TWAP galata started may still be running"
                .into(),
        ),
    }
}

/// **The TWAPs a record names on `alias` that may still be running**, by TWAP
/// id with their coin: the ones recorded within [`TWAP_RECORD_LIVE_MS`].
pub fn recorded_live(
    records: &[galata_wire::exec::TwapRecord],
    venue: &str,
    alias: &str,
    now_ms: u64,
) -> BTreeMap<u64, String> {
    let since_micros =
        i64::try_from(now_ms.saturating_sub(TWAP_RECORD_LIVE_MS)).unwrap_or(0) * 1000;
    records
        .iter()
        .filter(|r| r.venue.as_str() == venue && r.alias.as_str() == alias)
        .filter(|r| r.recorded_micros >= since_micros)
        .map(|r| (r.twap_id, Assets::coin(r.ticker.as_str(), r.dex.as_deref())))
        .collect()
}

/// The venue's answer to a TWAP placement: its TWAP id, or the outcome.
fn read_twap(answer: &Value) -> Result<u64, Outcome> {
    if answer["status"] != "ok" {
        return Err(read(answer));
    }
    let status = &answer["response"]["data"]["status"];
    if let Some(id) = status["running"]["twapId"].as_u64() {
        return Ok(id);
    }
    if let Some(why) = status["error"].as_str() {
        return Err(Outcome::VenueRefused(why.to_string()));
    }
    Err(Outcome::Failed(format!(
        "the venue's answer to a TWAP states no TWAP id: {answer}"
    )))
}

/// The venue's answer to a TWAP cancel.
fn read_twap_cancel(answer: &Value) -> Outcome {
    if answer["status"] != "ok" {
        return read(answer);
    }
    let status = &answer["response"]["data"]["status"];
    if status == "success" {
        return Outcome::Sent("cancelled".into());
    }
    if let Some(why) = status["error"].as_str() {
        return Outcome::VenueRefused(why.to_string());
    }
    Outcome::Failed(format!(
        "the venue's answer to a TWAP cancel says nothing: {answer}"
    ))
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

/// The venue's listing of open orders that the cancels read.
pub const OPEN_ORDERS: &str = "frontendOpenOrders";

/// **Whether an open order, as the venue lists it, is protective**
/// (`protective-orders`): it bears a client's mark and the venue's own row
/// says it is a trigger and reduce-only. The one function galata-exec's
/// start cancel, a halt and the guard all ask, so they cannot disagree.
pub fn protective(o: &Value) -> bool {
    client_id::is_protective(
        o["cloid"].as_str(),
        o["isTrigger"].as_bool(),
        o["reduceOnly"].as_bool(),
        |n| client_id::name_of(n).is_some(),
    )
}

/// Whether an open order bears a client's mark and its row does not state
/// whether it is a trigger or reduce-only: it is then not protective, is
/// cancelled with the rest, and the read is reported as incomplete.
pub fn kind_unread(o: &Value) -> bool {
    matches!(
        Placed::of(o["cloid"].as_str()),
        Placed::Client(id) if client_id::name_of(id.number).is_some()
    ) && (o["isTrigger"].as_bool().is_none() || o["reduceOnly"].as_bool().is_none())
}

/// **A shared account's protective orders, as last read from the venue**
/// (`execution-gateway`, "galata-exec reports its state"): how many, when,
/// and whether that read could state every client order's kind. No size and
/// no price.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Protective {
    /// How many protective orders the venue listed.
    pub count: usize,
    /// When it was read, in ms.
    pub read_ms: u64,
    /// Whether every client order's kind could be read. Where not, the ones
    /// it could not read are not counted and are cancelled as limit orders.
    pub every_kind_read: bool,
}

impl Protective {
    /// What one read of an account's open orders says.
    pub fn of(open: &[Value], read_ms: u64) -> Protective {
        Protective {
            count: open.iter().filter(|o| protective(o)).count(),
            read_ms,
            every_kind_read: !open.iter().any(kind_unread),
        }
    }
}

/// **A venue's instruments**: asset number and size decimals, by the coin
/// name the venue uses (`BTC`, `xyz:XYZ100`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Assets(pub BTreeMap<String, (u32, u32)>);

/// **Every open order on `sub`, on every dex `assets` lists**, from the
/// venue's fuller listing (`frontendOpenOrders`), which states of each order
/// whether it is a trigger and whether it is reduce-only: what decides
/// whether it is protective (`protective-orders`, design D1). Hyperliquid
/// answers for the main dex alone unless asked for another by name, so each
/// is asked: on 2026-12-03 every cancel, the halt's included, missed an
/// algo's `xyz` orders, which rested until cancelled by hand.
pub async fn open_orders<V: Venue>(
    venue: &V,
    sub: crate::sign::Address,
    assets: &Assets,
) -> Result<Vec<Value>, String> {
    let mut all = Vec::new();
    for dex in assets.dexes() {
        all.extend(open_orders_on(venue, sub, &dex).await?);
    }
    Ok(all)
}

/// The open orders on `sub` on one dex; `""` is the main one.
pub async fn open_orders_on<V: Venue>(
    venue: &V,
    sub: crate::sign::Address,
    dex: &str,
) -> Result<Vec<Value>, String> {
    let mut ask = json!({"type": OPEN_ORDERS, "user": sub.text()});
    if !dex.is_empty() {
        ask["dex"] = json!(dex);
    }
    let open = venue.info(ask).await.map_err(|e| e.to_string())?;
    Ok(open.as_array().into_iter().flatten().cloned().collect())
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

/// How far past its trigger price a market take-profit or stop-loss may
/// fill, in percent: what galata-desk has sent since it placed them itself.
pub const TRIGGER_SLIPPAGE_PCT: i64 = 10;

/// A perpetual's prices have at most this many decimals, less its size's.
const PERP_PRICE_DECIMALS: u32 = 6;

/// **The worst price a market trigger may fill at**: the venue takes a
/// market trigger as an order with a price of its own, which bounds the
/// fill. `TRIGGER_SLIPPAGE_PCT` past the trigger on the side it trades,
/// rounded as the venue's SDK rounds a price: five significant figures,
/// halves to even, then the instrument's price decimals.
pub fn trigger_worst(trigger: Decimal, buy: bool, size_decimals: u32) -> Decimal {
    let pct = Decimal::new(TRIGGER_SLIPPAGE_PCT, 2);
    let moved = if buy {
        trigger * (Decimal::ONE + pct)
    } else {
        trigger * (Decimal::ONE - pct)
    }
    .normalize();
    let five = if moved.is_zero() {
        moved
    } else {
        // The power of ten of the leading digit: 154.2 is 2, 0.0123 is -2.
        let digits = moved.mantissa().unsigned_abs().to_string().len() as i64;
        let keep = 4 - (digits - 1 - i64::from(moved.scale()));
        if keep >= 0 {
            moved.round_dp_with_strategy(keep as u32, RoundingStrategy::MidpointNearestEven)
        } else {
            let unit = Decimal::from(10u64.pow((-keep) as u32));
            (moved / unit).round_dp_with_strategy(0, RoundingStrategy::MidpointNearestEven) * unit
        }
    };
    five.round_dp_with_strategy(
        PERP_PRICE_DECIMALS.saturating_sub(size_decimals),
        RoundingStrategy::MidpointNearestEven,
    )
    .normalize()
}

fn tpsl_of(kind: TriggerKind) -> Tpsl {
    match kind {
        TriggerKind::TakeProfit => Tpsl::Tp,
        TriggerKind::StopLoss => Tpsl::Sl,
    }
}

/// A reduce-only market trigger, as the venue takes one: `size` is `0` for
/// one on the whole position.
fn trigger_wire(
    asset: u32,
    size_decimals: u32,
    buy: bool,
    kind: TriggerKind,
    at: Decimal,
    size: String,
    cloid: String,
) -> OrderWire {
    OrderWire {
        a: asset,
        b: buy,
        p: wire(trigger_worst(at, buy, size_decimals)),
        s: size,
        r: true,
        t: OrderKind::Trigger(Trigger {
            is_market: true,
            trigger_px: wire(at),
            tpsl: tpsl_of(kind),
        }),
        c: Some(cloid),
    }
}

/// **The orders one placement becomes, and how they relate**
/// (`protective-orders`, design D3). Each bears a client id.
///
/// * A limit order: itself, alone.
/// * A trigger on a held position: one reduce-only market trigger of size
///   `0`, which the venue reads as the whole position whatever it is then,
///   in the position grouping.
/// * An entry carrying a take-profit, a stop-loss or both: the entry, then
///   each as a reduce-only market trigger of the entry's size on the other
///   side, in the entry grouping, so they take effect when the entry fills.
///   Each child's id is derived from the entry's
///   ([`client_id::ClientId::child`]), so it bears the client's mark.
///
/// `by_client` says a granted client placed it: only then is the venue's
/// reduce-only flag ever sent on a limit order.
pub fn orders_of(
    p: &Place,
    asset: u32,
    size_decimals: u32,
    by_client: bool,
) -> Result<(Vec<OrderWire>, Grouping), String> {
    let buy = p.side == Side::Bid;
    if let Some(trigger) = &p.trigger {
        return Ok((
            vec![trigger_wire(
                asset,
                size_decimals,
                buy,
                trigger.kind,
                trigger.price,
                "0".into(),
                p.cloid.clone(),
            )],
            Grouping::PositionTpsl,
        ));
    }
    let mut orders = vec![OrderWire {
        a: asset,
        b: buy,
        p: wire(p.price),
        s: wire(p.size),
        // An algo's reduce-only is the strategy's, checked before; never
        // the venue's, which nets every strategy (`algo-pretrade-checks`).
        // A client's on a shared account is the account's, and the venue
        // enforces it (`shared-account-orders`).
        r: by_client && (p.reduce_only || p.venue_reduce_only),
        t: OrderKind::limit(match p.time_in_force {
            TimeInForce::Gtc => "Gtc",
            TimeInForce::Ioc => "Ioc",
            TimeInForce::Alo => "Alo",
        }),
        c: Some(p.cloid.clone()),
    }];
    let Some(attached) = &p.attached else {
        return Ok((orders, Grouping::Na));
    };
    let Some(entry) = client_id::ClientId::decode(&p.cloid) else {
        return Err(format!(
            "{} is no client's order: it carries no take-profit or stop-loss",
            p.cloid
        ));
    };
    let carried = [
        (TriggerKind::TakeProfit, attached.take_profit),
        (TriggerKind::StopLoss, attached.stop_loss),
    ];
    for (kind, at) in carried {
        if let Some(at) = at {
            orders.push(trigger_wire(
                asset,
                size_decimals,
                !buy,
                kind,
                at,
                wire(p.size),
                entry.child(kind).to_cloid(),
            ));
        }
    }
    Ok((orders, Grouping::NormalTpsl))
}

/// **The client id of the open order `id` on `coin`**, where it has one, or
/// the refusal: no such open order, one on another coin, or one bearing an
/// algo's mark, which is stopped by pausing or disabling its algo, or by a
/// halt (`shared-account-orders`, "An algo's order is never an owner
/// action's").
pub fn owner_order_of(open: &[Value], id: u64, coin: &str) -> Result<Option<String>, Outcome> {
    let Some(o) = open.iter().find(|o| o["oid"].as_u64() == Some(id)) else {
        return Err(Outcome::Refused(format!(
            "no open order {id}: it has filled or been cancelled"
        )));
    };
    if o["coin"].as_str() != Some(coin) {
        return Err(Outcome::Refused(format!(
            "order {id} is on {}, not {coin}",
            o["coin"].as_str().unwrap_or("no coin")
        )));
    }
    let cloid = o["cloid"].as_str();
    if let Placed::Algo(algo) = Placed::of(cloid) {
        return Err(Outcome::Refused(format!(
            "order {id} is algo number {}'s: pause or disable the algo to stop its orders",
            algo.number
        )));
    }
    Ok(cloid.map(str::to_string))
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
    /// A shared account's protective orders as last read; never stated for
    /// an algo account, which holds none.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub protective: Option<Protective>,
    /// Whether the start cancel found nothing left open.
    pub started_clean: bool,
    /// Whether the strategy window was rebuilt since the start.
    pub window_rebuilt: bool,
    /// Why it could not be, while it cannot.
    pub window_unbuilt: Option<String>,
    /// Startup could not verify this account's execution checkpoint.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub recovery_blocked: bool,
    /// Coins whose strategies do not sum to the venue's position.
    pub mismatched: Vec<String>,
    /// Coins no algo's fills were seen on, with when.
    pub no_algo_fills: BTreeMap<String, u64>,
    /// When the account window last delivered.
    pub account_frame_ms: Option<u64>,
    /// The dexes its strategies' or clients' open orders are on, the main
    /// one as `""`: what the guard reads first once the heartbeat is stale.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub open_dexes: Vec<String>,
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
    /// How many venue requests it failed, since it started, because its
    /// share of the venue budget was spent.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub budget_refused: u64,
    /// **How many routine reads it abandoned for time**, since it started
    /// (`execution-gateway`, "Abandoned routine reads are reported"): reads
    /// on its own timer the venue did not answer within
    /// [`crate::round::READ_DEADLINE`]. Stated when 0, so a report says the
    /// venue was never too slow, not that nothing is known.
    #[serde(default)]
    pub routine_reads_abandoned: u64,
    /// When the last one was abandoned, ms; none while none was.
    #[serde(default)]
    pub last_routine_read_abandoned_ms: Option<u64>,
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

/// Log a routine read that was abandoned for time, naming the read and the
/// account. A failed or spent read is said elsewhere, or not at all.
pub fn abandoned_note<T, E>(read: &crate::round::Read<T, E>, what: &str, alias: &str) {
    if matches!(read, crate::round::Read::Abandoned) {
        tracing::warn!(
            alias,
            read = what,
            "a routine read was abandoned: the venue did not answer in time; the round stops"
        );
    }
}

impl Report {
    /// Count `n` routine reads abandoned at `now_ms`.
    pub fn abandoned(&mut self, n: u64, now_ms: u64) {
        if n > 0 {
            self.routine_reads_abandoned += n;
            self.last_routine_read_abandoned_ms = Some(now_ms);
        }
    }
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

fn is_zero(n: &u64) -> bool {
    *n == 0
}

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
    // The schema its command is written under, and no other: a trigger under
    // the plain schema is what a reader from before would have signed as a
    // limit order (`protective-orders`, design D4).
    if let Err(why) = m.schema_read() {
        return Err(Outcome::Refused(why));
    }
    let alias = m.alias.as_str();
    let declared = a.declared();
    if !declared.iter().any(|d| d == alias) {
        return Err(Outcome::Refused(format!(
            "`{alias}` is not an execution account: galata-exec trades {declared:?} alone"
        )));
    }
    // A take-profit or stop-loss is a granted client's on a shared account,
    // and nobody else's (`protective-orders`): whatever reached the stream
    // for an algo account, or from an algo, is not signed. A cancel is never
    // held back by this.
    let bears_trigger = match &m.command {
        Command::Place(p) => p.bears_trigger(),
        Command::Amend { trigger, .. } => trigger.is_some(),
        _ => false,
    };
    if bears_trigger && !a.shared_accounts().is_shared(alias) {
        return Err(Outcome::Refused(format!(
            "`{alias}` is not a shared account: a take-profit or stop-loss is taken on a \
             shared account alone"
        )));
    }
    // An order named by the venue's id is the owner's clients' to act on,
    // and no other's (`shared-account-orders`, "The owner's clients act on
    // any non-algo order of a shared account"): not an algo's, and not
    // another client's, whatever reached the stream.
    if m.command.oid().is_some()
        && !m
            .client
            .as_deref()
            .is_some_and(|c| OWNER_CLIENTS.contains(&c))
    {
        return Err(Outcome::Refused(format!(
            "an order named by the venue's id is acted on by {} alone",
            OWNER_CLIENTS.join(" and ")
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
    executed: HashSet<(String, String)>,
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
    /// **The TWAPs it takes as running**, by alias and client id (`twap-orders`).
    twaps: BTreeMap<(String, String), Twap>,
    /// TWAPs started since last asked: for the record and the client's window.
    started_twaps: Vec<Twap>,
    /// TWAPs ended since last asked, with why: `client`, `venue: ...`,
    /// `finished`.
    ended_twaps: Vec<(Twap, String)>,
    pub(crate) sessions: BTreeMap<String, crate::live_checkpoint::Session>,
    /// Withdrawals given up with a blocked account, to tell their strategies.
    pub(crate) released: Vec<crate::live_checkpoint::Released>,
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
            twaps: BTreeMap::new(),
            started_twaps: Vec::new(),
            ended_twaps: Vec::new(),
            sessions: BTreeMap::new(),
            released: Vec::new(),
            report,
        }
    }

    /// The TWAPs started since last asked (`twap-orders`).
    pub fn take_started_twaps(&mut self) -> Vec<Twap> {
        std::mem::take(&mut self.started_twaps)
    }

    /// The TWAPs ended since last asked, each with why.
    pub fn take_ended_twaps(&mut self) -> Vec<(Twap, String)> {
        std::mem::take(&mut self.ended_twaps)
    }

    /// **A TWAP taken back after a restart** (design D10): from its record
    /// and its placement on the order stream.
    pub fn adopt_twap(&mut self, twap: Twap) {
        self.executed
            .insert((twap.alias.clone(), twap.cloid.clone()));
        self.twaps
            .insert((twap.alias.clone(), twap.cloid.clone()), twap);
    }

    /// The running TWAPs on `alias`.
    pub fn twaps_on(&self, alias: &str) -> Vec<&Twap> {
        self.twaps.values().filter(|t| t.alias == alias).collect()
    }

    /// **A slice of a running TWAP filled** `size`: the TWAP's client id, for
    /// the fill to be taken as the client's. A TWAP filled whole has ended.
    pub fn twap_filled(
        &mut self,
        alias: &str,
        twap_id: u64,
        trade_id: &str,
        size: Decimal,
    ) -> Option<String> {
        let cloid = self
            .twaps
            .values()
            .find(|t| t.alias == alias && t.twap_id == twap_id)?
            .cloid
            .clone();
        let key = (alias.to_owned(), cloid.clone());
        let twap = self.twaps.get_mut(&key)?;
        if twap.slice(trade_id, size)
            && let Some(done) = self.twaps.remove(&key)
        {
            self.ended_twaps.push((done, "finished".into()));
        }
        Some(cloid)
    }

    /// **TWAPs whose length has passed**, with the grace: ended as finished.
    pub fn expire_twaps(&mut self, now_ms: u64) {
        let due: Vec<_> = self
            .twaps
            .values()
            .filter(|t| t.ends_ms() <= now_ms)
            .map(|twap| (twap.alias.clone(), twap.cloid.clone()))
            .collect();
        for cloid in due {
            if let Some(done) = self.twaps.remove(&cloid) {
                self.ended_twaps.push((done, "finished".into()));
            }
        }
    }

    /// **Cancel the running TWAPs on `alias` that `which` selects**: each by
    /// the venue's TWAP cancel. One the venue says is no longer running is
    /// ended all the same. The first failure, where any, is the outcome.
    pub async fn cancel_twaps(
        &mut self,
        alias: &str,
        which: impl Fn(&Twap) -> bool,
        why: &str,
    ) -> Outcome {
        let chosen: Vec<Twap> = self
            .twaps
            .values()
            .filter(|t| t.alias == alias && which(t))
            .cloned()
            .collect();
        let mut outcome = Outcome::Sent(format!("{} TWAPs cancelled", chosen.len()));
        for twap in chosen {
            let one = self.cancel_twap(&twap, why).await;
            if matches!(one, Outcome::Failed(_) | Outcome::Refused(_))
                && matches!(outcome, Outcome::Sent(_))
            {
                outcome = one;
            }
        }
        outcome
    }

    async fn cancel_twap(&mut self, twap: &Twap, why: &str) -> Outcome {
        let Some((asset, _)) = self.assets.of(&twap.coin) else {
            return Outcome::Refused(format!("the venue lists no {}", twap.coin));
        };
        let action = Action::TwapCancel {
            a: asset,
            t: twap.twap_id,
        };
        let outcome = match self.send(&twap.alias, &action).await {
            Err(outcome) => outcome,
            Ok(answer) => read_twap_cancel(&answer),
        };
        match &outcome {
            Outcome::Sent(_) => {
                self.twaps.remove(&(twap.alias.clone(), twap.cloid.clone()));
                self.ended_twaps.push((twap.clone(), why.to_string()));
            }
            // Never placed, already cancelled, or filled: it runs no more.
            Outcome::VenueRefused(said) => {
                self.twaps.remove(&(twap.alias.clone(), twap.cloid.clone()));
                self.ended_twaps
                    .push((twap.clone(), format!("venue: {said}")));
            }
            _ => {}
        }
        outcome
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
            // Its resting orders and its running TWAPs, counted alike
            // (`twap-orders`, design D9).
            open_orders: book
                .and_then(|b| b.open_orders.get(&client_id::window_name(client)).cloned())
                .unwrap_or_default()
                .into_iter()
                .filter(|o| !o.twap)
                .chain(
                    self.twaps
                        .values()
                        .filter(|t| t.alias == alias && t.client == client)
                        .map(Twap::open_order),
                )
                .collect(),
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
        self.report.budget_refused = self.venue.budget_refused();
        for (alias, account) in &mut self.report.accounts {
            let dexes: BTreeSet<String> = self
                .books
                .get(alias)
                .into_iter()
                .flat_map(|book| book.open_orders.values().flatten())
                .map(|o| {
                    o.coin
                        .split_once(':')
                        .map_or("", |(dex, _)| dex)
                        .to_string()
                })
                .collect();
            account.open_dexes = dexes.into_iter().collect();
        }
    }

    fn sub(&self, alias: &str) -> Option<Address> {
        self.accounts.0.get(alias).copied()
    }

    fn account(&mut self, alias: &str) -> &mut AccountReport {
        self.report.accounts.entry(alias.to_string()).or_default()
    }

    pub(crate) fn fail(&mut self, why: String) {
        self.report.last_failure = Some((now_ms(), why));
    }

    /// **Send one action on `alias`**, counting it against the day.
    async fn send(&mut self, alias: &str, action: &Action) -> Result<Value, Outcome> {
        let sub = self
            .sub(alias)
            .ok_or_else(|| Outcome::Refused("no such account".into()))?;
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
        self.venue.exchange(body).await.map_err(|e| {
            // Metered refused before transport. Other exchange errors may
            // follow a successful submission and require reconciliation.
            if e.why == crate::run::BUDGET_SPENT {
                Outcome::Refused(e.why)
            } else {
                Outcome::Failed(e.to_string())
            }
        })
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
                if self.executed.contains(&(alias.to_owned(), p.cloid.clone())) {
                    return Outcome::Repeat;
                }
                if redelivered && self.known(sub, &p.cloid).await {
                    self.executed.insert((alias.to_owned(), p.cloid.clone()));
                    return Outcome::Repeat;
                }
                let coin = Assets::coin(p.ticker.as_str(), p.dex.as_deref());
                let Some((asset, size_decimals)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let (orders, grouping) = match orders_of(p, asset, size_decimals, client.is_some())
                {
                    Ok(built) => built,
                    Err(why) => return Outcome::Refused(why),
                };
                let action = Action::Order { orders, grouping };
                self.executed.insert((alias.to_owned(), p.cloid.clone()));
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
                trigger,
            } => {
                let coin = Assets::coin(ticker.as_str(), dex.as_deref());
                let Some((asset, size_decimals)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                self.cancelled_all
                    .remove(&(alias.to_string(), m.strategy.clone()));
                let order = match trigger {
                    // A trigger moved in place: the same venue order, still
                    // a reduce-only market trigger, at the new trigger price
                    // (`protective-orders`). Never a cancel and a new order.
                    Some(kind) => trigger_wire(
                        asset,
                        size_decimals,
                        *side == Side::Bid,
                        *kind,
                        *price,
                        wire(*size),
                        cloid.clone(),
                    ),
                    None => OrderWire {
                        a: asset,
                        b: *side == Side::Bid,
                        p: wire(*price),
                        s: wire(*size),
                        r: client.is_some() && *venue_reduce_only,
                        t: OrderKind::limit("Gtc"),
                        c: Some(cloid.clone()),
                    },
                };
                let action = Action::BatchModify {
                    modifies: vec![Modify {
                        oid: Oid::Cloid(cloid.clone()),
                        order,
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
            // **A TWAP order** (`twap-orders`): the venue's own, one signed
            // action; the venue slices it, and its id is kept for its fills
            // and its cancel.
            Command::PlaceTwap(t) => {
                let Some((client, _)) = &client else {
                    return Outcome::Refused(
                        "a TWAP is a granted client's, on a shared account".into(),
                    );
                };
                if self.executed.contains(&(alias.to_owned(), t.cloid.clone())) {
                    return Outcome::Repeat;
                }
                let coin = Assets::coin(t.ticker.as_str(), t.dex.as_deref());
                let Some((asset, _)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let action = Action::TwapOrder {
                    twap: TwapWire {
                        a: asset,
                        b: t.side == Side::Bid,
                        s: wire(t.size),
                        r: t.venue_reduce_only,
                        m: t.minutes,
                        t: false,
                    },
                };
                self.executed.insert((alias.to_owned(), t.cloid.clone()));
                // A lost answer is reported as unknown: no read of running
                // TWAPs is known to match it by (design D3, Risks).
                let answer = match self.send(alias, &action).await {
                    Err(outcome) => return outcome,
                    Ok(answer) => answer,
                };
                match read_twap(&answer) {
                    Err(outcome) => outcome,
                    Ok(twap_id) => {
                        let twap = Twap {
                            alias: alias.to_string(),
                            twap_id,
                            cloid: t.cloid.clone(),
                            client: client.clone(),
                            strategy: m.strategy.clone(),
                            ticker: t.ticker.clone(),
                            dex: t.dex.clone(),
                            coin,
                            side: t.side,
                            size: t.size,
                            filled: Decimal::ZERO,
                            counted: BTreeSet::new(),
                            minutes: t.minutes,
                            started_ms: now_ms(),
                        };
                        self.twaps
                            .insert((twap.alias.clone(), twap.cloid.clone()), twap.clone());
                        self.started_twaps.push(twap);
                        Outcome::Sent("running".into())
                    }
                }
            }
            Command::CancelTwap { cloid, .. } => {
                let Some(twap) = self.twaps.get(&(alias.to_owned(), cloid.clone())).cloned() else {
                    return Outcome::Refused(format!(
                        "no running TWAP {cloid} that galata recorded on {alias}"
                    ));
                };
                self.cancel_twap(&twap, "client").await
            }
            // **An owner's action on any non-algo order of a shared account**
            // (`add-telegram-app`, design D7): the order as the venue lists
            // it now, refused where it bears an algo's mark, and signed by
            // the venue's id. An amended order keeps its own client id, so it
            // stays the original client's.
            Command::AmendOid {
                oid,
                ticker,
                dex,
                side,
                price,
                size,
                venue_reduce_only,
                trigger,
                ..
            } => {
                let coin = Assets::coin(ticker.as_str(), dex.as_deref());
                let Some((asset, size_decimals)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let (id, cloid) = match self.owner_order(sub, alias, oid, &coin).await {
                    Ok(found) => found,
                    Err(outcome) => return outcome,
                };
                let mut order = match trigger {
                    Some(kind) => trigger_wire(
                        asset,
                        size_decimals,
                        *side == Side::Bid,
                        *kind,
                        *price,
                        wire(*size),
                        String::new(),
                    ),
                    None => OrderWire {
                        a: asset,
                        b: *side == Side::Bid,
                        p: wire(*price),
                        s: wire(*size),
                        r: *venue_reduce_only,
                        t: OrderKind::limit("Gtc"),
                        c: None,
                    },
                };
                order.c = cloid;
                let action = Action::BatchModify {
                    modifies: vec![Modify {
                        oid: Oid::Id(id),
                        order,
                    }],
                };
                self.answered(alias, &action).await
            }
            Command::CancelOid {
                oid, ticker, dex, ..
            } => {
                let coin = Assets::coin(ticker.as_str(), dex.as_deref());
                let Some((asset, _)) = self.assets.of(&coin) else {
                    return Outcome::Refused(format!("the venue lists no {coin}"));
                };
                let (id, _) = match self.owner_order(sub, alias, oid, &coin).await {
                    Ok(found) => found,
                    Err(outcome) => return outcome,
                };
                let action = Action::Cancel {
                    cancels: vec![CancelOne { a: asset, o: id }],
                };
                self.answered(alias, &action).await
            }
            Command::CancelStrategy | Command::CancelStrategyProtective => {
                // A client's cancel-all: its own client orders, and no order
                // placed by hand or by another client.
                // Its protective orders rest unless it asked for them too
                // (design D7).
                if let Some((name, number)) = client {
                    let all = matches!(m.command, Command::CancelStrategyProtective);
                    let orders = self
                        .cancel_open(alias, move |o| {
                            matches!(
                                Placed::of(o["cloid"].as_str()),
                                Placed::Client(id) if id.number == number
                            ) && (all || !protective(o))
                        })
                        .await;
                    // Its running TWAPs with them (`shared-account-orders`).
                    let twaps = self
                        .cancel_twaps(alias, |t| t.client == name, "client")
                        .await;
                    return match (&orders, twaps) {
                        (
                            Outcome::Sent(_) | Outcome::Repeat,
                            failed @ (Outcome::Failed(_) | Outcome::Refused(_)),
                        ) => failed,
                        _ => orders,
                    };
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
                    .cancel_open(alias, |o| {
                        o["cloid"]
                            .as_str()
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

    /// **The order an owner's action names, as the venue lists it now**:
    /// its id and its own client id, or the refusal (`shared-account-orders`,
    /// "An algo's order is never an owner action's"). What galata-markets
    /// checked is asked again of the venue, so an order that bears an algo's
    /// mark is never signed for whatever reached the stream.
    async fn owner_order(
        &mut self,
        sub: Address,
        alias: &str,
        oid: &str,
        coin: &str,
    ) -> Result<(u64, Option<String>), Outcome> {
        let id: u64 = oid.parse().map_err(|_| {
            Outcome::Refused(format!("{oid:?} is not one of the venue's order ids"))
        })?;
        let open = self.open_on(sub).await.map_err(Outcome::Failed)?;
        self.note_protective(alias, &open);
        let order = owner_order_of(&open, id, coin)?;
        Ok((id, order))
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
            Err(outcome) => outcome,
            Ok(answer) => read(&answer),
        }
    }

    /// Send a placement, an algo's or a client's, and keep the venue's id of
    /// the order it made beside its client id: resting or filled at once.
    async fn placed(&mut self, alias: &str, action: &Action, cloid: &str) -> Outcome {
        match self.send(alias, action).await {
            Err(outcome) => outcome,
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

    /// **What a read of `alias`'s open orders says of its protective
    /// orders**, kept for the report where the account is shared. A client
    /// order whose kind the venue did not state is a failure, said once per
    /// read (`protective-orders`, "The venue's listing does not say").
    fn note_protective(&mut self, alias: &str, open: &[Value]) {
        if !self.shared.is_shared(alias) {
            return;
        }
        let read = Protective::of(open, now_ms());
        if !read.every_kind_read {
            self.fail(format!(
                "{alias}: the venue did not state the kind of every client order: \
                 the ones it did not are cancelled as limit orders"
            ));
        }
        self.account(alias).protective = Some(read);
    }

    /// **Read each shared account's protective orders** for the report: what
    /// keeps the count true between cancels, as triggers are placed, fire
    /// and are cancelled.
    pub async fn read_protective(&mut self) {
        let aliases: Vec<String> = self.accounts.0.keys().cloned().collect();
        for alias in aliases {
            if !self.shared.is_shared(&alias) {
                continue;
            }
            let Some(sub) = self.sub(&alias) else {
                continue;
            };
            match self.open_on(sub).await {
                Ok(open) => self.note_protective(&alias, &open),
                Err(why) => self.fail(format!("{alias}: its open orders were not read: {why}")),
            }
        }
    }

    /// **What galata-exec cancels on `alias` without being asked for that
    /// order**: at its start and on a halt. Every open order on an algo
    /// account; on a shared account each one bearing a galata mark, except a
    /// protective one, and no order placed by hand.
    fn swept(&self, alias: &str) -> impl Fn(&Value) -> bool + use<V> {
        let shared = self.shared.is_shared(alias);
        let galatas = self.galatas();
        move |o| !shared || (galatas(o["cloid"].as_str()) && !protective(o))
    }

    /// **Cancel each open order on `alias` that `which` picks**, by its
    /// client id where it has one; how many, as the venue answered.
    async fn cancel_open(&mut self, alias: &str, which: impl Fn(&Value) -> bool) -> Outcome {
        let Some(sub) = self.sub(alias) else {
            return Outcome::Refused(format!("`{alias}` is not an execution account"));
        };
        let open = match self.open_on(sub).await {
            Ok(open) => open,
            Err(e) => return Outcome::Failed(e),
        };
        self.note_protective(alias, &open);
        let mut cancels = Vec::new();
        for o in &open {
            if !which(o) {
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
    /// bearing a galata mark, except a protective one, and no other; asked
    /// again until none of those is open. Nothing new is sent before this
    /// returns `Ok`.
    pub async fn start_cancel(&mut self) -> Result<(), String> {
        let aliases: Vec<String> = self.accounts.0.keys().cloned().collect();
        for alias in aliases {
            let sub = self.sub(&alias).expect("listed");
            // On a shared account, what was placed by hand and what is
            // protective is left resting and is not waited for.
            let mine = self.swept(&alias);
            let mut clean = false;
            for _ in 0..5 {
                let open = self.open_on(sub).await?;
                if !open.iter().any(&mine) {
                    self.note_protective(&alias, &open);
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
                Outcome::Refused(why) | Outcome::VenueRefused(why) | Outcome::Failed(why) => {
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

    /// **The minute's margins read through a round** (`execution-gateway`,
    /// "A routine read is abandoned when the venue is slow to answer"): each
    /// account in the cursor's order, its mode then its margin. The first
    /// read that fails, is abandoned or finds the round spent ends it, and
    /// leaves that account's mode as last read. Returns whether the round
    /// ended before every account was read.
    pub async fn margins_in(
        &mut self,
        round: &mut crate::round::Round,
        cursor: &mut crate::round::Cursor,
    ) -> bool {
        use crate::round::Read;
        let aliases: Vec<(String, Address)> = self
            .accounts
            .0
            .iter()
            .map(|(a, s)| (a.clone(), *s))
            .collect();
        let order = cursor.order(&aliases);
        let (mut asked, mut answered) = (0, 0);
        let mut stopped = false;
        for (alias, sub) in &order {
            asked += 1;
            let mode = match round
                .read(
                    self.venue
                        .info(json!({"type": "userAbstraction", "user": sub.text()})),
                )
                .await
            {
                Read::Answered(v) => v.as_str().map(str::to_string),
                other => {
                    stopped = true;
                    if matches!(other, Read::Spent) {
                        asked -= 1;
                    }
                    abandoned_note(&other, "margins", alias);
                    break;
                }
            };
            let pooled = matches!(mode.as_deref(), Some("unifiedAccount" | "portfolioMargin"));
            let kind = if pooled {
                "spotClearinghouseState"
            } else {
                "clearinghouseState"
            };
            if let other @ (Read::Failed(_) | Read::Abandoned | Read::Spent) = round
                .read(self.venue.info(json!({"type": kind, "user": sub.text()})))
                .await
            {
                stopped = true;
                abandoned_note(&other, "margins", alias);
                break;
            }
            answered += 1;
            let a = self.account(alias);
            a.mode = mode;
            a.daily_cap = pooled.then_some(UNIFIED_DAILY_ACTIONS);
        }
        cursor.done(answered, asked, order.len());
        stopped
    }

    /// **Each shared account's protective orders, read through a round.** The
    /// first read that fails, is abandoned or finds the round spent ends it;
    /// an account not read keeps its last count. Returns whether every
    /// shared account was read.
    pub async fn read_protective_in(
        &mut self,
        round: &mut crate::round::Round,
        cursor: &mut crate::round::Cursor,
    ) -> bool {
        use crate::round::Read;
        let shared: Vec<(String, Address)> = self
            .accounts
            .0
            .iter()
            .filter(|(a, _)| self.shared.is_shared(a))
            .map(|(a, s)| (a.clone(), *s))
            .collect();
        let order = cursor.order(&shared);
        let (mut asked, mut answered) = (0, 0);
        for (alias, sub) in &order {
            let read = round
                .read(open_orders(&self.venue, *sub, &self.assets))
                .await;
            match read {
                Read::Answered(open) => {
                    asked += 1;
                    answered += 1;
                    self.note_protective(alias, &open);
                }
                Read::Failed(why) => {
                    asked += 1;
                    self.fail(format!("{alias}: its open orders were not read: {why}"));
                    break;
                }
                Read::Abandoned => {
                    asked += 1;
                    abandoned_note::<(), String>(&Read::Abandoned, "protective orders", alias);
                    break;
                }
                Read::Spent => break,
            }
        }
        cursor.done(answered, asked, order.len());
        answered == order.len()
    }

    /// **A halt or a resume** (`execution-gateway`): a halt cancels every open
    /// order on an algo account, on a shared account each one bearing a
    /// galata mark, except a protective one, and no other, and refuses new
    /// ones until resumed.
    pub async fn set_halt(&mut self, alias: &str, halted: bool) -> Option<Outcome> {
        self.sub(alias)?;
        self.account(alias).halted = halted;
        if halted {
            let first = self.halted.insert(alias.to_string());
            if first {
                let mine = self.swept(alias);
                let orders = self.cancel_open(alias, mine).await;
                // And every running TWAP galata started there (`twap-orders`):
                // a halt stops what adds exposure. One placed by hand runs on.
                let twaps = self.cancel_twaps(alias, |_| true, "operator").await;
                return Some(match (&orders, twaps) {
                    (
                        Outcome::Sent(_) | Outcome::Repeat,
                        failed @ (Outcome::Failed(_) | Outcome::Refused(_)),
                    ) => failed,
                    _ => orders,
                });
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
        // A take-profit or stop-loss rests waiting for its price: the venue
        // answers its placement with that word alone, and no order id.
        Some(s) if s.as_str() == Some("waitingForTrigger") => Outcome::Sent("resting".into()),
        // Any other word of the venue's is passed on as the word, never as
        // its JSON text (quotes and all).
        Some(s) => Outcome::Sent(s.as_str().map_or_else(|| s.to_string(), str::to_string)),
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

    /// *Three reads abandoned* and *None abandoned* (`execution-gateway`,
    /// "Abandoned routine reads are reported"): the count is stated when 0.
    #[test]
    fn the_report_states_the_routine_reads_abandoned_and_when_the_last_was() {
        let mut report = Report::default();
        let none = serde_json::to_value(&report).unwrap();
        assert_eq!(none["routine_reads_abandoned"], 0);
        assert!(none["last_routine_read_abandoned_ms"].is_null());
        report.abandoned(0, 1_000);
        assert_eq!(report.last_routine_read_abandoned_ms, None);
        report.abandoned(2, 1_000);
        report.abandoned(1, 2_000);
        let three = serde_json::to_value(&report).unwrap();
        assert_eq!(three["routine_reads_abandoned"], 3);
        assert_eq!(three["last_routine_read_abandoned_ms"], 2_000);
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
            schema: command.schema(),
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
            trigger: None,
            attached: None,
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
            trigger: None,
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
    fn a_trigger_placed_rests_and_a_bare_word_of_the_venues_is_passed_on_without_quotes() {
        let answer = |status: Value| json!({"status": "ok", "response": {"type": "order", "data": {"statuses": [status]}}});
        // What the venue answered a position stop-loss with, on 2026-12-13.
        assert_eq!(
            read(&answer(json!("waitingForTrigger"))),
            Outcome::Sent("resting".into())
        );
        assert_eq!(
            read(&answer(json!("someNewWord"))),
            Outcome::Sent("someNewWord".into())
        );
        assert_eq!(
            read(&answer(json!({"resting": {"oid": 7}}))),
            Outcome::Sent("resting".into())
        );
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

    // --- The report names the dexes with open orders (`bound-exec-venue-waits`).

    #[tokio::test]
    async fn a_beat_reports_the_dexes_its_open_orders_are_on() {
        let v = Standin::default();
        let mut e = exec(&v).await;
        e.beat();
        assert!(e.report.accounts["acct_s1"].open_dexes.is_empty());
        let on = |coin: &str| galata_wire::exec::window::OpenOrder {
            coin: coin.into(),
            side: Side::Bid,
            cloid: cloid(7, 1),
            order_id: "1".into(),
            remaining: None,
            price: None,
            trigger: None,
            twap: false,
        };
        e.book_mut("acct_s1")
            .open_orders
            .insert("s1".into(), vec![on("BTC"), on("xyz:XYZ100")]);
        e.book_mut("acct_s1")
            .open_orders
            .insert("s2".into(), vec![on("xyz:XYZ100")]);
        e.beat();
        assert_eq!(
            e.report.accounts["acct_s1"].open_dexes,
            vec!["".to_string(), "xyz".to_string()]
        );
        assert_eq!(e.report.budget_refused, 0);
    }

    // --- A cancel-all that waited behind another is already done
    //     (`keep-exec-up`).

    fn reads_of_open_orders(v: &Standin) -> usize {
        v.with(|s| s.asked.iter().filter(|k| *k == OPEN_ORDERS).count())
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
            trigger: None,
            attached: None,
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
        // Every read was of the fuller listing, which states each order's
        // kind, and never of the plain one (`protective-orders`, design D1).
        let asked = v.with(|s| s.asked.clone());
        assert!(asked.iter().any(|k| k == OPEN_ORDERS));
        assert!(!asked.iter().any(|k| k == "openOrders"), "{asked:?}");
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

    // --- A take-profit and a stop-loss, as the venue takes them
    //     (`protective-orders`, design D3). The shapes are pinned by vectors
    //     made with the venue's own SDK: one wrong byte signs as another
    //     wallet.

    /// A vector's action as MessagePack, in hex.
    fn vector(name: &str) -> String {
        let all: Value =
            serde_json::from_str(include_str!("../tests/fixtures/signing_vectors.json")).unwrap();
        all["vectors"]
            .as_array()
            .unwrap()
            .iter()
            .find(|v| v["name"] == name)
            .unwrap_or_else(|| panic!("no vector {name}"))["msgpack"]
            .as_str()
            .unwrap()
            .trim_start_matches("0x")
            .to_string()
    }

    fn encoded(action: &Action) -> String {
        crate::sign::hex(&crate::sign::encode(action))
    }

    fn dec(text: &str) -> Decimal {
        Decimal::from_str(text).unwrap()
    }

    #[test]
    fn a_market_triggers_own_price_is_ten_percent_past_it_rounded_as_the_venue_rounds() {
        // A sell fills no lower than 10% under its trigger, a buy no higher
        // than 10% over: the SDK's own figures.
        assert_eq!(trigger_worst(dec("160"), false, 2), dec("144"));
        assert_eq!(trigger_worst(dec("148"), false, 2), dec("133.2"));
        assert_eq!(trigger_worst(dec("63"), false, 2), dec("56.7"));
        assert_eq!(trigger_worst(dec("150"), true, 2), dec("165"));
        // Five significant figures, halves to even.
        assert_eq!(trigger_worst(dec("95123"), false, 5), dec("85611"));
        assert_eq!(trigger_worst(dec("101234.5"), true, 5), dec("111360"));
        // And no more decimals than the instrument's prices have: six less
        // its size's.
        assert_eq!(trigger_worst(dec("0.123456"), false, 2), dec("0.1111"));
        assert_eq!(trigger_worst(dec("1.23456"), false, 4), dec("1.11"));
    }

    #[test]
    fn an_entry_with_its_children_is_one_action_as_the_venues_sdk_encodes_it() {
        let entry = client_id::ClientId::derive(1, "o-1").unwrap();
        let place = Place {
            cloid: entry.to_cloid(),
            ticker: Ticker::new("ETH").unwrap(),
            dex: None,
            side: Side::Bid,
            size: dec("1.5"),
            price: dec("66.5"),
            time_in_force: TimeInForce::Gtc,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: Some(galata_wire::exec::Attached {
                take_profit: Some(dec("72")),
                stop_loss: Some(dec("63")),
            }),
        };
        let (mut orders, grouping) = orders_of(&place, 4, 2, true).unwrap();
        assert_eq!(grouping, Grouping::NormalTpsl);
        // Each bears a client id: the entry its own, each child one derived
        // from it, which is its client's as the entry's is.
        let ids: Vec<String> = orders.iter().map(|o| o.c.clone().unwrap()).collect();
        assert_eq!(ids[0], entry.to_cloid());
        assert_eq!(ids[1], entry.child(TriggerKind::TakeProfit).to_cloid());
        assert_eq!(ids[2], entry.child(TriggerKind::StopLoss).to_cloid());
        for id in &ids {
            assert!(
                matches!(Placed::of(Some(id)), Placed::Client(c) if c.number == 1),
                "{id}"
            );
        }
        // With the vector's own ids in place, byte for byte what the venue's
        // SDK signs: entry, take-profit, stop-loss, the children reduce-only
        // market triggers of the entry's size on the other side.
        for (order, id) in orders.iter_mut().zip([
            "0x00000000000000000000000000000abc",
            "0x0123456789abcdef0123456789abcdef",
            "0xffffffffffffffffffffffffffffffff",
        ]) {
            order.c = Some(id.into());
        }
        assert_eq!(
            encoded(&Action::Order { orders, grouping }),
            vector("entry_with_tpsl_cloid")
        );
    }

    #[test]
    fn an_entry_carrying_one_child_sends_that_one_and_an_algos_entry_carries_none() {
        let entry = client_id::ClientId::derive(1, "o-1").unwrap();
        let mut place = Place {
            cloid: entry.to_cloid(),
            ticker: Ticker::new("BTC").unwrap(),
            dex: None,
            side: Side::Ask,
            size: dec("0.1"),
            price: dec("100000"),
            time_in_force: TimeInForce::Gtc,
            reduce_only: false,
            venue_reduce_only: false,
            trigger: None,
            attached: Some(galata_wire::exec::Attached {
                take_profit: None,
                stop_loss: Some(dec("103000")),
            }),
        };
        let (orders, grouping) = orders_of(&place, 0, 5, true).unwrap();
        assert_eq!(grouping, Grouping::NormalTpsl);
        assert_eq!(orders.len(), 2);
        // A short entry's stop buys, reduce-only, no higher than 10% over.
        let stop = serde_json::to_value(&orders[1]).unwrap();
        assert_eq!(stop["b"], true);
        assert_eq!(stop["r"], true);
        assert_eq!(stop["s"], "0.1");
        assert_eq!(stop["p"], "113300");
        assert_eq!(
            stop["t"],
            json!({"trigger": {"isMarket": true, "triggerPx": "103000", "tpsl": "sl"}})
        );
        // An id that is no client's has no children to derive: not built.
        place.cloid = cloid(7, 1);
        let why = orders_of(&place, 0, 5, false).unwrap_err();
        assert!(why.contains("is no client's order"), "{why}");
    }

    #[test]
    fn a_trigger_on_a_position_and_its_amendment_encode_as_the_venues_sdk_does() {
        let on_position = |kind, at: &str| Place {
            cloid: client_id::ClientId::derive(1, at).unwrap().to_cloid(),
            ticker: Ticker::new("XYZ100").unwrap(),
            dex: Some("xyz".into()),
            // It closes a long: it sells.
            side: Side::Ask,
            size: Decimal::ZERO,
            price: dec(at),
            time_in_force: TimeInForce::Gtc,
            reduce_only: true,
            venue_reduce_only: true,
            trigger: Some(galata_wire::exec::Trigger {
                kind,
                price: dec(at),
            }),
            attached: None,
        };
        let mut both = Vec::new();
        for (kind, at) in [
            (TriggerKind::TakeProfit, "160"),
            (TriggerKind::StopLoss, "148"),
        ] {
            let (orders, grouping) = orders_of(&on_position(kind, at), 110_001, 2, true).unwrap();
            // One order, in the position grouping, of size zero: the venue
            // reads that as the whole position, whatever it is when it
            // triggers. Reduce-only, and it bears the client's id.
            assert_eq!(grouping, Grouping::PositionTpsl);
            assert_eq!(orders.len(), 1);
            assert_eq!(orders[0].s, "0");
            assert!(orders[0].r);
            assert!(matches!(
                Placed::of(orders[0].c.as_deref()),
                Placed::Client(c) if c.number == 1
            ));
            both.extend(orders);
        }
        // The SDK's vector places the pair with a size and no client id;
        // with those two fields as the vector has them, the rest is byte
        // for byte the same.
        for order in &mut both {
            order.s = "10".into();
            order.c = None;
        }
        assert_eq!(
            encoded(&Action::Order {
                orders: both,
                grouping: Grouping::PositionTpsl
            }),
            vector("position_tpsl")
        );

        // A stop moved to 150 is the same kind of order at the new price.
        let mut moved = trigger_wire(
            110_001,
            2,
            false,
            TriggerKind::StopLoss,
            dec("150"),
            "10".into(),
            String::new(),
        );
        moved.c = None;
        assert_eq!(
            encoded(&Action::BatchModify {
                modifies: vec![Modify {
                    oid: Oid::Id(607_756_224_300),
                    order: moved
                }]
            }),
            vector("modify_trigger")
        );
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
                twap_usd: None,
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

        fn slow(v: &Standin, kind: &str, secs: u64) {
            v.with(|s| {
                s.delays
                    .insert(kind.to_string(), std::time::Duration::from_secs(secs));
            });
        }

        /// *Hyperliquid's minute reads*: the first read is abandoned after
        /// 4 s, the rest wait for the next minute, which starts with them;
        /// what the abandoned read would have set is left as it was.
        #[tokio::test(start_paused = true)]
        async fn an_unanswered_margins_read_is_abandoned_and_the_next_minute_starts_after_it() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.account("acct").mode = Some("before".into());
            slow(&v, "userAbstraction", 3_600);
            let mut cursor = crate::round::Cursor::default();
            let mut round = crate::round::Round::start();
            let began = tokio::time::Instant::now();
            assert!(e.margins_in(&mut round, &mut cursor).await);
            assert_eq!(began.elapsed(), crate::round::READ_DEADLINE);
            assert_eq!(round.abandoned(), 1);
            assert_eq!(e.report.accounts["acct"].mode.as_deref(), Some("before"));
            let asked = |v: &Standin| {
                v.with(|s| s.asked.iter().filter(|k| *k == "userAbstraction").count())
            };
            assert_eq!(asked(&v), 1);
            // The venue answers again: the next minute starts with `acct_s1`.
            v.with(|s| s.delays.clear());
            let before = v.with(|s| s.asked.len());
            let mut round = crate::round::Round::start();
            assert!(!e.margins_in(&mut round, &mut cursor).await);
            let order: Vec<String> = v.with(|s| s.asked[before..].to_vec());
            assert_eq!(order[0], "userAbstraction");
            assert_eq!(round.abandoned(), 0);
            // Both read in the next minute: the mode left is replaced.
            for alias in ["acct", "acct_s1"] {
                assert_eq!(e.report.accounts[alias].mode.as_deref(), Some("default"));
            }
        }

        /// An abandoned protective read keeps the account's last count, and
        /// says the read was not finished.
        #[tokio::test(start_paused = true)]
        async fn an_abandoned_protective_read_keeps_the_last_count() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            let mut cursor = crate::round::Cursor::default();
            assert!(
                e.read_protective_in(&mut crate::round::Round::start(), &mut cursor)
                    .await
            );
            let last = e.report.accounts["acct"].protective;
            assert!(last.is_some());
            slow(&v, OPEN_ORDERS, 3_600);
            let mut round = crate::round::Round::start();
            assert!(!e.read_protective_in(&mut round, &mut cursor).await);
            assert_eq!(round.abandoned(), 1);
            assert_eq!(e.report.accounts["acct"].protective, last);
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
                trigger: None,
                attached: None,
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

        // --- add-exec-twap-orders: a TWAP from a granted client

        fn twap_rules(twap_usd: &str) -> Shared {
            let table = ClientTable {
                accounts: vec!["acct".into()],
                order_usd: Some("1000".into()),
                instrument_usd: Some("5000".into()),
                twap_usd: Some(twap_usd.into()),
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

        /// `mcp`'s TWAP on BTC: `size` over 60 minutes, valued at a mid of 100.
        fn twap(c: &str, side: Side, size: &str, reduce: bool) -> Command {
            Command::PlaceTwap(galata_wire::exec::PlaceTwap {
                cloid: c.into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                size: Decimal::from_str(size).unwrap(),
                minutes: 60,
                mid: Decimal::from(100),
                venue_reduce_only: reduce,
            })
        }

        fn twap_cancel(c: &str) -> Command {
            Command::CancelTwap {
                cloid: c.into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            }
        }

        #[tokio::test]
        async fn a_twap_is_checked_again_signed_as_the_venues_own_and_recorded() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            // 40 at a mid of 100 is 4,000 USD: above the TWAP limit.
            let big = from_client("acct", twap(&mine("tw-1"), Side::Bid, "40", false));
            let why = refused(e.handle(&big, false).await);
            assert!(why.contains("twap_usd"), "{why}");
            assert!(sent(&v).is_empty(), "not signed");

            let m = from_client("acct", twap(&mine("tw-2"), Side::Bid, "20", false));
            assert_eq!(e.handle(&m, false).await, Outcome::Sent("running".into()));
            let all = sent(&v);
            assert_eq!(all.len(), 1);
            // The venue's own action, on the master with no vault, never
            // randomised.
            assert!(all[0]["vaultAddress"].is_null(), "{}", all[0]);
            assert_eq!(
                all[0]["action"],
                json!({"type": "twapOrder", "twap": {
                    "a": all[0]["action"]["twap"]["a"], "b": true, "s": "20",
                    "r": false, "m": 60, "t": false}})
            );
            let started = e.take_started_twaps();
            assert_eq!(started.len(), 1);
            assert_eq!(started[0].cloid, mine("tw-2"));
            assert_eq!(started[0].client, "mcp");
            assert_eq!(started[0].strategy, "hyperliquid");
            assert!(started[0].twap_id > 0);
            // A repeat is not sent again.
            assert_eq!(e.handle(&m, false).await, Outcome::Repeat);
            assert_eq!(sent(&v).len(), 1);
            // It is listed with the client's own orders, for the instrument
            // limit to count: 20 running (2,000) and 9 more (900) pass 5,000.
            let more = from_client("acct", order(&mine("o-1"), Side::Bid, "9", "100", false));
            assert_eq!(
                e.handle(&more, false).await,
                Outcome::Sent("resting".into())
            );
            let view = e.client_view("acct", "mcp");
            assert!(
                view.open_orders
                    .iter()
                    .any(|o| o.twap && o.cloid == mine("tw-2"))
            );
        }

        #[tokio::test]
        async fn a_twap_the_venue_refuses_is_said_in_its_words_and_not_kept() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            v.with(|s| s.refusing = Some("Invalid TWAP duration: 1 min(s)".into()));
            let m = from_client("acct", twap(&mine("tw-1"), Side::Bid, "1", false));
            assert_eq!(
                e.handle(&m, false).await,
                Outcome::VenueRefused("Invalid TWAP duration: 1 min(s)".into())
            );
            assert!(e.take_started_twaps().is_empty());
            assert!(e.twaps_on("acct").is_empty());
        }

        #[tokio::test]
        async fn a_twap_is_cancelled_by_its_id_and_ends_for_its_client() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            let m = from_client("acct", twap(&mine("tw-1"), Side::Bid, "1", false));
            e.handle(&m, false).await;
            let id = e.take_started_twaps()[0].twap_id;
            let c = from_client("acct", twap_cancel(&mine("tw-1")));
            assert_eq!(e.handle(&c, false).await, Outcome::Sent("cancelled".into()));
            let last = sent(&v).last().unwrap().clone();
            assert_eq!(last["action"]["type"], "twapCancel");
            assert_eq!(last["action"]["t"], id);
            let ended = e.take_ended_twaps();
            assert_eq!(ended.len(), 1);
            assert_eq!(ended[0].1, "client");
            // One galata never recorded is refused, unsigned.
            let before = sent(&v).len();
            let why = refused(
                e.handle(&from_client("acct", twap_cancel(&mine("tw-9"))), false)
                    .await,
            );
            assert!(why.contains("no running TWAP"), "{why}");
            assert_eq!(sent(&v).len(), before);
        }

        #[tokio::test]
        async fn a_clients_cancel_all_stops_its_twaps_with_its_orders() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            e.handle(
                &from_client("acct", twap(&mine("tw-1"), Side::Bid, "1", false)),
                false,
            )
            .await;
            e.handle(&from_client("acct", buy(&mine("o-1"))), false)
                .await;
            let all = from_client("acct", Command::CancelStrategy);
            assert!(matches!(e.handle(&all, false).await, Outcome::Sent(_)));
            assert!(e.twaps_on("acct").is_empty());
            assert!(
                v.with(|s| s.twaps.values().all(Vec::is_empty)),
                "the venue's TWAP is cancelled"
            );
            assert!(v.open_on(MASTER).is_empty());
        }

        #[tokio::test]
        async fn recovered_twaps_with_equal_ids_are_independent() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            let msg = from_client("acct", twap(&mine("same"), Side::Bid, "2", false));
            assert_eq!(e.handle(&msg, false).await, Outcome::Sent("running".into()));
            let mut other = e.take_started_twaps().pop().unwrap();
            let id = other.twap_id;
            other.alias = "other".into();
            e.adopt_twap(other);
            for (trade, qty) in [
                (" ", Decimal::ONE),
                ("a", -Decimal::ONE),
                ("a", Decimal::ONE),
                ("a", Decimal::ONE),
            ] {
                assert_eq!(e.twap_filled("acct", id, trade, qty), Some(mine("same")));
            }
            assert_eq!(e.twaps_on("acct")[0].filled, Decimal::ONE);
            assert_eq!(e.twaps_on("other")[0].filled, Decimal::ZERO);
            e.twap_filled("other", id, "a", Decimal::TWO);
            assert!(e.twaps_on("other").is_empty());
            assert_eq!(e.take_ended_twaps()[0].0.alias, "other");
            assert_eq!(e.handle(&msg, true).await, Outcome::Repeat);
            e.expire_twaps(u64::MAX);
            assert_eq!(e.take_ended_twaps()[0].0.alias, "acct");
        }

        #[tokio::test]
        async fn a_twap_ends_when_its_slices_fill_it_or_its_length_passes() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            e.handle(
                &from_client("acct", twap(&mine("tw-1"), Side::Bid, "2", false)),
                false,
            )
            .await;
            e.handle(
                &from_client("acct", twap(&mine("tw-2"), Side::Ask, "1", false)),
                false,
            )
            .await;
            let started = e.take_started_twaps();
            let (one, two) = (started[0].twap_id, started[1].twap_id);
            // A slice is the client's by its TWAP id; another TWAP's id, or
            // none galata started, is nobody's.
            assert_eq!(
                e.twap_filled("acct", one, "t-1", Decimal::ONE),
                Some(mine("tw-1"))
            );
            // The same fill again, as a replay brings it: counted once.
            assert_eq!(
                e.twap_filled("acct", one, "t-1", Decimal::ONE),
                Some(mine("tw-1"))
            );
            assert_eq!(e.twap_filled("acct", 424_242, "t-9", Decimal::ONE), None);
            let left = e.client_view("acct", "mcp");
            let listed = left
                .open_orders
                .iter()
                .find(|o| o.cloid == mine("tw-1"))
                .unwrap();
            assert_eq!(listed.remaining, Some(Decimal::ONE));
            // Filled whole: finished.
            e.twap_filled("acct", one, "t-2", Decimal::ONE);
            let ended = e.take_ended_twaps();
            assert_eq!(ended.len(), 1);
            assert_eq!((ended[0].0.twap_id, ended[0].1.as_str()), (one, "finished"));
            // Its length and the grace passed: finished.
            let ends = e.twaps_on("acct")[0].ends_ms();
            e.expire_twaps(ends - 1);
            assert!(e.take_ended_twaps().is_empty());
            e.expire_twaps(ends);
            assert_eq!(e.take_ended_twaps()[0].0.twap_id, two);
        }

        #[test]
        fn which_twaps_a_halt_or_the_guard_cancels() {
            let of = |ids: &[u64]| -> BTreeMap<u64, String> {
                ids.iter().map(|id| (*id, "BTC".to_string())).collect()
            };
            let ids = |m: BTreeMap<u64, String>| m.into_keys().collect::<Vec<u64>>();
            // Both read: the running ones galata recorded, and no hand one.
            assert_eq!(
                ids(twaps_to_cancel(Some(&of(&[1, 2])), Some(&of(&[2, 3]))).unwrap()),
                vec![2]
            );
            // The record unreadable: every running one.
            assert_eq!(
                ids(twaps_to_cancel(Some(&of(&[1, 2])), None).unwrap()),
                vec![1, 2]
            );
            // No read of the venue's: every recorded one.
            assert_eq!(
                ids(twaps_to_cancel(None, Some(&of(&[2, 3]))).unwrap()),
                vec![2, 3]
            );
            // None running, or none recorded: nothing.
            assert!(
                twaps_to_cancel(Some(&of(&[])), Some(&of(&[2])))
                    .unwrap()
                    .is_empty()
            );
            assert!(twaps_to_cancel(None, Some(&of(&[]))).unwrap().is_empty());
            // Neither: said, never taken as "none".
            let why = twaps_to_cancel(None, None).unwrap_err();
            assert!(why.contains("may still be running"), "{why}");
        }

        #[test]
        fn only_a_record_young_enough_to_run_is_cancelled_again() {
            let now = 10 * TWAP_RECORD_LIVE_MS;
            let record = |id: u64, alias: &str, ms: u64| galata_wire::exec::TwapRecord {
                venue: VenueName::new("hyperliquid").unwrap(),
                alias: Account::new(alias).unwrap(),
                twap_id: id,
                client: "mcp".into(),
                cloid: mine("tw"),
                strategy: "hyperliquid".into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                recorded_micros: (ms * 1000) as i64,
            };
            let records = vec![
                record(1, "acct", now - 1_000),
                record(2, "acct", now - TWAP_RECORD_LIVE_MS - 1),
                record(3, "acct_s3", now - 1_000),
            ];
            let live = recorded_live(&records, "hyperliquid", "acct", now);
            assert_eq!(live.keys().copied().collect::<Vec<_>>(), vec![1]);
            assert_eq!(live[&1], "BTC");
        }

        #[tokio::test]
        async fn a_halt_cancels_galatas_running_twaps_and_leaves_a_hand_one() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            e.handle(
                &from_client("acct", twap(&mine("tw-1"), Side::Bid, "1", false)),
                false,
            )
            .await;
            let ours = e.take_started_twaps()[0].twap_id;
            // One started on the venue's own site.
            v.with(|s| {
                s.twaps
                    .entry(MASTER.to_lowercase())
                    .or_default()
                    .push((99_999, 0))
            });
            e.set_halt("acct", true).await;
            let running: Vec<u64> = v.with(|s| {
                s.twaps[&MASTER.to_lowercase()]
                    .iter()
                    .map(|t| t.0)
                    .collect()
            });
            assert_eq!(
                running,
                vec![99_999],
                "the hand TWAP runs on, galata's {ours} is cancelled"
            );
            let ended = e.take_ended_twaps();
            assert_eq!(
                (ended[0].0.twap_id, ended[0].1.as_str()),
                (ours, "operator")
            );
            // A new TWAP is refused while halted; a cancel is still taken.
            let why = refused(
                e.handle(
                    &from_client("acct", twap(&mine("tw-2"), Side::Bid, "1", false)),
                    false,
                )
                .await,
            );
            assert!(why.contains("halted"), "{why}");
        }

        #[tokio::test]
        async fn an_algo_or_an_algo_account_is_refused_a_twap_unsigned() {
            let v = Standin::default();
            let mut e = exec_with(&v, twap_rules("3000")).await;
            let algo = message("acct_s1", "s1", twap(&cloid(7, 1), Side::Bid, "1", false));
            let why = refused(e.handle(&algo, false).await);
            assert!(why.contains("granted client"), "{why}");
            let on_algo_account =
                from_client("acct_s1", twap(&mine("tw-1"), Side::Bid, "1", false));
            refused(e.handle(&on_algo_account, false).await);
            assert!(sent(&v).is_empty());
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
                twap_usd: None,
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
                trigger: None,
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
        async fn a_trigger_under_the_plain_schema_is_refused_and_a_cancel_never_is() {
            use galata_wire::exec::{SCHEMA, Trigger, TriggerKind};
            let v = Standin::default();
            v.rest(MASTER, Some(&mine("o-1")));
            let mut e = exec(&v).await;
            let stop = {
                let Command::Place(mut p) = order(&mine("sl-1"), Side::Ask, "0", "80", true) else {
                    unreachable!()
                };
                p.trigger = Some(Trigger {
                    kind: TriggerKind::StopLoss,
                    price: p.price,
                });
                Command::Place(p)
            };
            // Under its own schema it is read, and held to a trigger's own
            // checks: the account is flat, so there is nothing to protect.
            let why = refused(e.handle(&from_client("acct", stop.clone()), false).await);
            assert!(why.contains("no position to protect"), "{why}");
            // Under the plain schema, where a reader from before would have
            // signed a limit order: refused for the schema.
            let mut mislabelled = from_client("acct", stop);
            mislabelled.schema = SCHEMA;
            let why = refused(e.handle(&mislabelled, false).await);
            assert!(why.contains("schema 1 does not match"), "{why}");
            assert!(sent(&v).is_empty());
            // A cancel-all that asks for protective orders too is taken.
            let all = from_client("acct", Command::CancelStrategyProtective);
            assert_eq!(all.schema, 2);
            assert_eq!(
                e.handle(&all, false).await,
                Outcome::Sent("1 cancelled".into())
            );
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

        // --- add-telegram-app: the owner's order actions, by the venue's id

        /// `mcp` and `telegram` both named for the master.
        fn owner_rules() -> Shared {
            let table = |n: &str| ClientTable {
                accounts: vec!["acct".into()],
                order_usd: Some(n.into()),
                instrument_usd: Some("5000".into()),
                twap_usd: None,
                price_band_pct: Written::Whole(5),
                orders_per_minute: 10,
            };
            Shared::resolve(
                "hyperliquid",
                &["acct_s1".to_string()],
                &["acct".to_string()],
                &BTreeMap::from([
                    ("mcp".to_string(), table("1000")),
                    ("telegram".to_string(), table("1000")),
                ]),
            )
            .unwrap()
        }

        fn by(client: &str, command: Command) -> Message {
            Message {
                schema: command.schema(),
                client: Some(client.into()),
                ..from_client("acct", command)
            }
        }

        fn cancel_oid(oid: u64) -> Command {
            Command::CancelOid {
                oid: oid.to_string(),
                cloid: None,
                of: "venue".into(),
                login: Some("owner@example.com".into()),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            }
        }

        fn amend_oid(oid: u64, cloid: Option<&str>, price: &str) -> Command {
            Command::AmendOid {
                oid: oid.to_string(),
                cloid: cloid.map(str::to_string),
                of: "mcp".into(),
                login: Some("owner@example.com".into()),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side: Side::Bid,
                price: Decimal::from_str(price).unwrap(),
                size: Decimal::ONE,
                venue_reduce_only: false,
                trigger: None,
            }
        }

        #[tokio::test]
        async fn telegram_cancels_an_order_placed_on_the_venue_by_its_id() {
            let v = Standin::default();
            let hand = v.rest(MASTER, None);
            let kept = v.rest(MASTER, Some(&mine("o-1")));
            let mut e = exec_with(&v, owner_rules()).await;
            let m = by("telegram", cancel_oid(hand));
            assert_eq!(m.schema, galata_wire::exec::SCHEMA_OWNER);
            assert_eq!(m.message_id(), format!("acct:cancel-oid:{hand}"));
            assert!(matches!(e.handle(&m, false).await, Outcome::Sent(_)));
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![kept], "that order alone is cancelled");
            let last = sent(&v).last().cloned().unwrap();
            assert_eq!(last["action"]["type"], "cancel");
            assert_eq!(last["action"]["cancels"][0]["o"], hand);
        }

        #[tokio::test]
        async fn an_amended_order_keeps_its_own_client_id() {
            let v = Standin::default();
            let mcps = v.rest(MASTER, Some(&mine("o-1")));
            let mut e = exec_with(&v, owner_rules()).await;
            let m = by("telegram", amend_oid(mcps, Some(&mine("o-1")), "99"));
            assert!(matches!(e.handle(&m, false).await, Outcome::Sent(_)));
            let last = sent(&v).last().cloned().unwrap();
            assert_eq!(last["action"]["type"], "batchModify");
            let modify = &last["action"]["modifies"][0];
            assert_eq!(modify["oid"], mcps);
            assert_eq!(modify["order"]["c"], mine("o-1"), "still mcp's order");
            assert_eq!(modify["order"]["p"], "99");
            // One placed on the venue stays without a client id.
            let hand = v.rest(MASTER, None);
            let m = by("telegram", amend_oid(hand, None, "98"));
            assert!(matches!(e.handle(&m, false).await, Outcome::Sent(_)));
            let last = sent(&v).last().cloned().unwrap();
            assert!(last["action"]["modifies"][0]["order"].get("c").is_none());
        }

        #[tokio::test]
        async fn an_order_bearing_an_algos_mark_is_never_an_owner_actions() {
            let v = Standin::default();
            // An algo's id on the master: what reached the stream however it
            // did, it is not signed.
            let algos = v.rest(MASTER, Some(&cloid(7, 1)));
            let mut e = exec_with(&v, owner_rules()).await;
            let before = sent(&v).len();
            for command in [
                cancel_oid(algos),
                amend_oid(algos, Some(&cloid(7, 1)), "99"),
            ] {
                let why = refused(e.handle(&by("telegram", command), false).await);
                assert!(why.contains("pause or disable"), "{why}");
            }
            assert_eq!(sent(&v).len(), before, "nothing signed");
            assert_eq!(v.open_on(MASTER).len(), 1);
            // Nor an order the venue no longer lists.
            let why = refused(e.handle(&by("telegram", cancel_oid(424_242)), false).await);
            assert!(why.contains("no open order 424242"), "{why}");
        }

        #[tokio::test]
        async fn only_the_owners_clients_act_by_the_venues_id() {
            let v = Standin::default();
            let hand = v.rest(MASTER, None);
            let mut e = exec_with(&v, owner_rules()).await;
            let why = refused(e.handle(&by("mcp", cancel_oid(hand)), false).await);
            assert!(why.contains("desk and telegram alone"), "{why}");
            // Nor any algo, on its own account or another.
            let algo = Message {
                schema: galata_wire::exec::SCHEMA_OWNER,
                ..message("acct_s1", "s1", cancel_oid(hand))
            };
            let why = refused(e.handle(&algo, false).await);
            assert!(why.contains("desk and telegram alone"), "{why}");
            assert_eq!(v.open_on(MASTER).len(), 1);
        }

        #[tokio::test]
        async fn a_halted_account_takes_an_owners_cancel_and_no_amendment() {
            let v = Standin::default();
            let stop = v.rest_stop(MASTER);
            let hand = v.rest(MASTER, None);
            let mut e = exec_with(&v, owner_rules()).await;
            e.set_halt("acct", true).await;
            // The halt left both: neither bears a galata mark.
            assert_eq!(v.open_on(MASTER).len(), 2);
            let why = refused(
                e.handle(&by("telegram", amend_oid(hand, None, "99")), false)
                    .await,
            );
            assert!(why.contains("acct is halted"), "{why}");
            assert!(matches!(
                e.handle(&by("telegram", cancel_oid(hand)), false).await,
                Outcome::Sent(_)
            ));
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![stop]);
        }

        #[test]
        fn an_owner_action_under_another_schema_is_refused() {
            let mut m = by("telegram", cancel_oid(1));
            m.schema = galata_wire::exec::SCHEMA;
            assert!(m.schema_read().unwrap_err().contains("written under 4"));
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

        // --- A take-profit and a stop-loss (`protective-orders`)

        fn dec(text: &str) -> Decimal {
            Decimal::from_str(text).unwrap()
        }

        /// `mcp`'s trigger on the position `acct` holds in BTC, closing on
        /// `side`, as galata-markets publishes one.
        fn trigger(c: &str, side: Side, kind: TriggerKind, at: &str) -> Command {
            Command::Place(Place {
                cloid: c.into(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side,
                size: Decimal::ZERO,
                price: dec(at),
                time_in_force: TimeInForce::Gtc,
                reduce_only: true,
                venue_reduce_only: true,
                trigger: Some(galata_wire::exec::Trigger {
                    kind,
                    price: dec(at),
                }),
                attached: None,
            })
        }

        fn stop(c: &str, at: &str) -> Command {
            trigger(c, Side::Ask, TriggerKind::StopLoss, at)
        }

        fn holding(e: &mut Exec<Standin>, size: &str) {
            e.book_mut("acct").account.insert("BTC".into(), dec(size));
        }

        #[tokio::test]
        async fn a_clients_stop_loss_reaches_the_venue_as_one_reduce_only_trigger() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            holding(&mut e, "1");
            let m = from_client("acct", stop(&mine("a-stop"), "95000"));
            assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
            let all = sent(&v);
            assert_eq!(all.len(), 1, "one request");
            let action = &all[0]["action"];
            assert_eq!(action["type"], "order");
            assert_eq!(action["grouping"], "positionTpsl");
            let orders = action["orders"].as_array().unwrap();
            assert_eq!(orders.len(), 1);
            // A reduce-only sell trigger at 95,000 bearing mcp's mark, for
            // the whole position.
            assert_eq!(orders[0]["b"], false);
            assert_eq!(orders[0]["r"], true);
            assert_eq!(orders[0]["s"], "0");
            assert_eq!(orders[0]["c"], mine("a-stop"));
            assert_eq!(
                orders[0]["t"],
                json!({"trigger": {"isMarket": true, "triggerPx": "95000", "tpsl": "sl"}})
            );
            // Signed for the shared master, as its limit orders are.
            assert!(all[0]["vaultAddress"].is_null());
            assert_eq!(v.open_on(MASTER).len(), 1);
        }

        #[tokio::test]
        async fn an_entry_with_both_is_one_request_of_three_orders() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            let entry = ClientId::derive(1, "o-1").unwrap();
            let mut command = order(&entry.to_cloid(), Side::Bid, "0.005", "100000", false);
            if let Command::Place(p) = &mut command {
                p.attached = Some(galata_wire::exec::Attached {
                    take_profit: Some(dec("105000")),
                    stop_loss: Some(dec("97000")),
                });
            }
            let outcome = e.handle(&from_client("acct", command), false).await;
            assert_eq!(outcome, Outcome::Sent("resting".into()));
            let all = sent(&v);
            assert_eq!(all.len(), 1, "one request reaches the venue");
            let action = &all[0]["action"];
            assert_eq!(action["grouping"], "normalTpsl");
            let orders = action["orders"].as_array().unwrap();
            assert_eq!(orders.len(), 3);
            assert_eq!(orders[0]["c"], entry.to_cloid());
            assert_eq!(orders[0]["r"], false);
            for (child, kind, tpsl, at) in [
                (&orders[1], TriggerKind::TakeProfit, "tp", "105000"),
                (&orders[2], TriggerKind::StopLoss, "sl", "97000"),
            ] {
                assert_eq!(child["b"], false, "the side opposite the entry");
                assert_eq!(child["r"], true);
                assert_eq!(child["s"], "0.005");
                assert_eq!(child["c"], entry.child(kind).to_cloid());
                assert_eq!(child["t"]["trigger"]["tpsl"], tpsl);
                assert_eq!(child["t"]["trigger"]["triggerPx"], at);
                assert_eq!(child["t"]["trigger"]["isMarket"], true);
            }
        }

        #[tokio::test]
        async fn a_refused_entry_leaves_no_child_and_gives_the_venues_reason() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            v.with(|s| s.refusing = Some("Insufficient margin to place order.".into()));
            let mut command = order(&mine("o-1"), Side::Bid, "0.005", "100000", false);
            if let Command::Place(p) = &mut command {
                p.attached = Some(galata_wire::exec::Attached {
                    take_profit: None,
                    stop_loss: Some(dec("97000")),
                });
            }
            assert_eq!(
                e.handle(&from_client("acct", command), false).await,
                Outcome::VenueRefused("Insufficient margin to place order.".into())
            );
            assert!(v.open_on(MASTER).is_empty(), "nothing rests");
        }

        #[tokio::test]
        async fn galata_exec_checks_a_trigger_again_whatever_reached_the_stream() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            holding(&mut e, "1");

            // For an algo account, from a client: not a shared account.
            let why = refused(
                e.handle(&from_client("acct_s1", stop(&mine("s-1"), "95000")), false)
                    .await,
            );
            assert!(why.contains("`acct_s1` is not a shared account"), "{why}");
            // For an algo account, as an algo's: the same, and no algo's
            // checks are what stops it.
            let algos = message("acct_s1", "s1", stop(&cloid(7, 1), "95000"));
            let why = refused(e.handle(&algos, false).await);
            assert!(
                why.contains("a take-profit or stop-loss is taken on a shared account alone"),
                "{why}"
            );
            // An algo's on the shared account is no algo's to place there.
            let algos = message("acct", "s1", stop(&cloid(7, 2), "95000"));
            let why = refused(e.handle(&algos, false).await);
            assert!(why.contains("no algo's"), "{why}");

            // The closing side: a buy trigger on a long would add to it.
            let wrong = trigger(&mine("s-2"), Side::Bid, TriggerKind::StopLoss, "95000");
            let why = refused(e.handle(&from_client("acct", wrong), false).await);
            assert!(why.contains("would not close it"), "{why}");

            // Flat by galata-exec's own state, whatever galata-markets saw.
            holding(&mut e, "0");
            let why = refused(
                e.handle(&from_client("acct", stop(&mine("s-3"), "95000")), false)
                    .await,
            );
            assert!(why.contains("no position to protect"), "{why}");

            // Halted: nothing new, a stop included.
            holding(&mut e, "1");
            e.set_halt("acct", true).await;
            let why = refused(
                e.handle(&from_client("acct", stop(&mine("s-4"), "95000")), false)
                    .await,
            );
            assert!(why.contains("halted"), "{why}");

            assert!(
                sent(&v).iter().all(|b| b["action"]["type"] != "order"),
                "no order was signed"
            );
        }

        #[tokio::test]
        async fn a_trigger_is_amended_in_place_by_one_modify_and_no_cancel() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            holding(&mut e, "1");
            let id = mine("a-stop");
            e.handle(&from_client("acct", stop(&id, "95000")), false)
                .await;
            let before = sent(&v).len();
            let moved = Command::Amend {
                cloid: id.clone(),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
                side: Side::Ask,
                price: dec("96000"),
                size: Decimal::ZERO,
                venue_reduce_only: true,
                trigger: Some(TriggerKind::StopLoss),
            };
            let outcome = e.handle(&from_client("acct", moved.clone()), false).await;
            assert!(matches!(outcome, Outcome::Sent(_)), "{outcome:?}");
            let after = sent(&v);
            assert_eq!(after.len(), before + 1, "one request");
            let action = &after[before]["action"];
            assert_eq!(action["type"], "batchModify");
            let modifies = action["modifies"].as_array().unwrap();
            assert_eq!(modifies.len(), 1);
            // The same venue order, named by its id, still a reduce-only
            // market stop for the whole position, now at 96,000.
            assert_eq!(modifies[0]["oid"], id);
            let order = &modifies[0]["order"];
            assert_eq!(order["c"], id);
            assert_eq!(order["r"], true);
            assert_eq!(order["s"], "0");
            assert_eq!(
                order["t"],
                json!({"trigger": {"isMarket": true, "triggerPx": "96000", "tpsl": "sl"}})
            );
            assert!(
                after.iter().all(|b| !["cancel", "cancelByCloid"]
                    .contains(&b["action"]["type"].as_str().unwrap())),
                "no cancel: the position is never without it"
            );
            assert_eq!(v.open_on(MASTER).len(), 1, "it still rests");

            // Halted: an amendment is refused, and the cancel is taken.
            e.set_halt("acct", true).await;
            let why = refused(e.handle(&from_client("acct", moved), false).await);
            assert!(why.contains("halted"), "{why}");
        }

        // --- A protective order is left resting by every automatic cancel
        //     (`protective-orders`; `execution-gateway`)

        #[test]
        fn what_is_protective_is_read_from_the_venues_row_alone() {
            let client = mine("a-stop");
            // A client's mark, a trigger, reduce-only: protective.
            assert!(protective(
                &json!({"cloid": client, "isTrigger": true, "reduceOnly": true})
            ));
            // A client's limit order; a trigger that is not reduce-only; a
            // row that does not say: none is.
            for row in [
                json!({"cloid": client, "isTrigger": false, "reduceOnly": false}),
                json!({"cloid": client, "isTrigger": true, "reduceOnly": false}),
                json!({"cloid": client, "isTrigger": true}),
                json!({"cloid": client, "reduceOnly": true}),
                json!({"cloid": client}),
                // An algo's mark is never protective, whatever the row says.
                json!({"cloid": cloid(7, 1), "isTrigger": true, "reduceOnly": true}),
                // Nor an order placed by hand: it is not galata's at all.
                json!({"cloid": DESK, "isTrigger": true, "reduceOnly": true}),
                json!({"isTrigger": true, "reduceOnly": true}),
            ] {
                assert!(!protective(&row), "{row}");
            }
            // A client order's missing flag is a failed read; a hand order's
            // is nothing of galata's to read.
            assert!(kind_unread(&json!({"cloid": client, "isTrigger": true})));
            assert!(kind_unread(&json!({"cloid": client})));
            assert!(!kind_unread(
                &json!({"cloid": client, "isTrigger": false, "reduceOnly": false})
            ));
            assert!(!kind_unread(&json!({"cloid": DESK})));
            assert!(!kind_unread(&json!({})));
        }

        #[tokio::test]
        async fn the_start_cancel_takes_a_clients_limit_and_leaves_its_stop() {
            let v = Standin::default();
            let limit = v.rest(MASTER, Some(&mine("o-1")));
            let stop = v.rest_trigger(MASTER, &mine("a-stop"));
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![stop], "the stop-loss still rests");
            assert!(!left.contains(&limit));
            // A protective order left resting does not hold the start back,
            // and new client orders are then taken.
            assert!(e.report.accounts["acct"].started_clean);
            let m = from_client("acct", buy(&mine("o-2")));
            assert_eq!(e.handle(&m, false).await, Outcome::Sent("resting".into()));
        }

        #[tokio::test]
        async fn an_algo_account_loses_everything_whatever_the_venue_says_of_it() {
            let v = Standin::default();
            // A reduce-only trigger bearing a client's mark, one bearing an
            // algo's, and one placed by hand: on an algo account every order
            // is galata-exec's, and none is protective.
            v.rest_trigger(SUB, &mine("a-stop"));
            v.rest_trigger(SUB, &cloid(7, 1));
            v.rest_stop(SUB);
            v.rest(SUB, Some(&cloid(7, 2)));
            // An algo's mark on the shared account is galata's and never
            // protective either.
            v.rest_trigger(MASTER, &cloid(7, 3));
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            assert!(v.open_on(SUB).is_empty(), "cleared whole");
            assert!(v.open_on(MASTER).is_empty(), "an algo's mark is cancelled");
            assert!(e.report.accounts["acct_s1"].protective.is_none());
        }

        #[tokio::test]
        async fn an_order_whose_kind_the_venue_does_not_state_is_cancelled_and_reported() {
            let v = Standin::default();
            v.rest_unstated(MASTER, &mine("who-knows"));
            let stop = v.rest_trigger(MASTER, &mine("a-stop"));
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![stop], "the unknown one is not left resting");
            let (_, why) = e.report.last_failure.clone().expect("reported");
            assert!(
                why.contains("did not state the kind of every client order"),
                "{why}"
            );
            // The read that found it said so; the one after the cancel reads
            // every kind again.
            assert!(e.report.accounts["acct"].started_clean);
            let read = e.report.accounts["acct"].protective.unwrap();
            assert_eq!((read.count, read.every_kind_read), (1, true));
        }

        #[tokio::test]
        async fn a_read_that_cannot_state_a_kind_says_so_in_the_report() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            v.rest_unstated(MASTER, &mine("who-knows"));
            v.rest_trigger(MASTER, &mine("a-stop"));
            e.read_protective().await;
            let read = e.report.accounts["acct"].protective.unwrap();
            assert_eq!(read.count, 1, "the unknown one is not counted");
            assert!(!read.every_kind_read);
            // A read for the report cancels nothing.
            assert_eq!(v.open_on(MASTER).len(), 2);
            assert!(sent(&v).is_empty());
        }

        #[tokio::test]
        async fn a_halt_takes_a_clients_limits_and_leaves_its_stop() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            v.rest(MASTER, Some(&mine("o-1")));
            v.rest_xyz(MASTER, Some(&mine("o-2")));
            let stop = v.rest_trigger(MASTER, &mine("a-stop"));
            let far = v.rest_trigger_xyz(MASTER, &mine("b-stop"));
            let desk_stop = v.rest_stop(MASTER);
            assert_eq!(
                e.set_halt("acct", true).await,
                Some(Outcome::Sent("2 cancelled".into()))
            );
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![stop, far, desk_stop], "on both dexes");
            let why = refused(
                e.handle(&from_client("acct", buy(&mine("o-3"))), false)
                    .await,
            );
            assert!(why.contains("acct is halted"), "{why}");
            // The client still removes its own stop while halted.
            let cancel = Command::Cancel {
                cloid: mine("a-stop"),
                ticker: Ticker::new("BTC").unwrap(),
                dex: None,
            };
            let outcome = e.handle(&from_client("acct", cancel), false).await;
            assert!(matches!(outcome, Outcome::Sent(_)), "{outcome:?}");
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![far, desk_stop]);
        }

        #[tokio::test]
        async fn a_clients_cancel_all_leaves_its_stops_unless_it_asks_for_them() {
            let v = Standin::default();
            let mut e = exec(&v).await;
            v.rest(MASTER, Some(&mine("o-1")));
            let stop = v.rest_trigger(MASTER, &mine("a-stop"));
            let desk_stop = v.rest_stop(MASTER);
            // Another client's stop is never this client's to cancel.
            let other = ClientId::derive(2, "its-stop").unwrap().to_cloid();
            let others = v.rest_trigger(MASTER, &other);
            let all = from_client("acct", Command::CancelStrategy);
            assert_eq!(
                e.handle(&all, false).await,
                Outcome::Sent("1 cancelled".into())
            );
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![stop, desk_stop, others]);
            // Asked for: its own stop goes, and nobody else's.
            let all = from_client("acct", Command::CancelStrategyProtective);
            assert_eq!(
                e.handle(&all, false).await,
                Outcome::Sent("1 cancelled".into())
            );
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![desk_stop, others]);
        }

        #[tokio::test]
        async fn protective_orders_after_a_restart_are_counted_with_no_size_or_price() {
            let v = Standin::default();
            v.rest_trigger(MASTER, &mine("a-stop"));
            v.rest_trigger_xyz(MASTER, &mine("b-stop"));
            // Not counted: the desk's stop, and a client's limit order, which
            // the start cancels.
            v.rest_stop(MASTER);
            v.rest(MASTER, Some(&mine("o-1")));
            let before = now_ms();
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            e.beat();
            let report = serde_json::to_value(&e.report).unwrap();
            let read = &report["accounts"]["acct"]["protective"];
            assert_eq!(read["count"], 2);
            assert_eq!(read["every_kind_read"], true);
            assert!(read["read_ms"].as_u64().unwrap() >= before);
            // Exactly those three facts: no size, no price, no id.
            assert_eq!(read.as_object().unwrap().len(), 3);
            // An algo account states none.
            assert!(report["accounts"]["acct_s1"].get("protective").is_none());

            // The count follows the venue: one fires, the next read says one.
            v.with(|s| {
                s.open
                    .get_mut(MASTER)
                    .unwrap()
                    .retain(|o| o.asset != 0 || o.cloid.is_none())
            });
            e.read_protective().await;
            assert_eq!(e.report.accounts["acct"].protective.unwrap().count, 1);
        }

        #[tokio::test]
        async fn a_partly_filled_entry_cancelled_at_the_start_leaves_its_children() {
            let v = Standin::default();
            // An entry of mcp's with a part still resting, and the children
            // it carried, which the venue rests once any of it has filled:
            // reduce-only triggers under the ids derived from the entry's.
            let entry = ClientId::derive(1, "o-1").unwrap();
            let resting = v.rest(MASTER, Some(&entry.to_cloid()));
            let tp = v.rest_trigger(MASTER, &entry.child(TriggerKind::TakeProfit).to_cloid());
            let sl = v.rest_trigger(MASTER, &entry.child(TriggerKind::StopLoss).to_cloid());
            let mut e = exec(&v).await;
            e.start_cancel().await.unwrap();
            let left: Vec<u64> = v.open_on(MASTER).iter().map(|o| o.oid).collect();
            assert_eq!(left, vec![tp, sl], "they protect the part that filled");
            assert!(!left.contains(&resting));
            assert_eq!(e.report.accounts["acct"].protective.unwrap().count, 2);
            // One cancel, of the entry alone.
            let all = sent(&v);
            assert_eq!(all.len(), 1);
            assert_eq!(all[0]["action"]["cancels"].as_array().unwrap().len(), 1);
        }
    }
}
