//! **Each strategy's own view of a shared real account** (`strategy-window`,
//! tasks 7.1 to 7.3).
//!
//! ```text
//!   the venue's fill history (rebuild) --+
//!   the account window: fills ----------+--> by cloid --> algo # --> strategy
//!   (dedup by trade id)                                       |
//!                                                             v
//!   each strategy's positions, at its own average cost   --> published
//!   the account window: positions --> sum of strategies == venue ? --> mismatched
//! ```
//!
//! A fill whose order bears no algo's client id is **no algo's**: it is held
//! apart, and its coin's strategies no longer sum to the venue's position,
//! so the coin is mismatched until they do again.
//!
//! The venue's positions and its fills arrive apart, in either order, so
//! after every fill the two disagree for a moment. A coin is called
//! mismatched only once they have disagreed for [`SETTLE_MS`]: until
//! 2026-12-04 it was called so at once, and an algo's next order after its
//! own fill was refused.
//!
//! The fold is galata-exec's own, kept small: position and average entry per
//! strategy and coin. Realised PnL, fees and funding by strategy are
//! galata-markets' drill-down's, which folds the same fills.
//!
//! # A shared account (`add-exec-shared-accounts`)
//!
//! An account the owner also trades by hand has no history galata-exec could
//! attribute: most of its fills are no algo's and no client's. So it is not
//! rebuilt. It is reconciled **against its position at start**:
//!
//! ```text
//!   the venue's positions when galata-exec started  (the baseline)
//!   + every fill the account window states since, whoever placed it
//!   == the venue's position as last stated ?  --> mismatched where not
//! ```
//!
//! A mismatch there means what it means on an algo account: the venue saw a
//! fill that galata's history did not. A position opened or changed by hand
//! is not one. Restarting takes a new baseline.
//!
//! # The hand's position on an algo account (`adopt-hand-positions-on-algo-accounts`)
//!
//! Where adoption is on ([`Window::adopting`]), what the venue holds beyond
//! the strategies' positions is **the hand's**, and no mismatch:
//!
//! ```text
//!   sum of strategies + the hand's  == the venue's ?
//!        |                |                 | no, for SETTLE_MS:  mismatched
//!        |                |                 | no, for the grace:  adopted
//!        |                +-- no algo's stated fills + what was adopted
//!        +-- unchanged by an adoption, always
//! ```
//!
//! A hand fill the account window states moves the hand's position at once.
//! A difference no fill states is mismatched as before, and after the grace
//! is adopted: the hand's position takes it, and the coin is matched. No
//! order is sent. Nothing is stored: after a restart the same remainder is
//! adopted again. A fill the history missed is adopted the same way, and
//! adopted back once it is read and its strategy takes it.

//!
//! # A fill whose owner the venue did not state (`reattribute-unanswered-algo-fills`)
//!
//! The account window states a fill by its venue order id alone. Where
//! galata-exec does not know the order, it asks the venue whose it is, and
//! the venue may not answer. Such a fill is **undetermined**, not no algo's:
//!
//! ```text
//!   order known (placed here, or seen in an update or a set) --> its strategy
//!   unknown, the venue names an algo's client id             --> its strategy
//!   unknown, the venue states no client id                   --> no algo's
//!   unknown, the venue does not answer                       --> undetermined:
//!        held with the hand's, asked again ([`ASK_FIRST_MS`] doubling to
//!        [`ASK_MOST_MS`]), no algo's after [`ASK_FOR_MS`]
//!   learnt later to be an algo's, from any of the above       --> moved to it
//! ```
//!
//! # An instrument one algo owns (`resync-algo-to-venue`)
//!
//! On an algo account, a coin in exactly one algo's scope is that algo's
//! ([`Window::set_owners`]), and its strategy follows the venue there:
//!
//! ```text
//!   a fill no algo placed, in an owned coin  --> the owner's, at its price
//!   an unknown order's fill, in an owned coin --> the owner's at once
//!   the venue differs for the grace           --> the owner's position is
//!                                                 the venue's, size and entry
//!   the hand holds a coin that becomes owned  --> the owner takes it
//! ```
//!
//! Each of these but a fill of the owner's own order is a **resync**: no
//! order is sent, the strategy's position set names the coin and when
//! ([`Window::resynced`]), and the report states it. The hand holds nothing
//! in an owned coin. A rebuild states no resync: it only folds.
//!
//! Moving a fill takes it out of the hand's position at its own price and
//! into the strategy's, so the hand's size is what it was and the venue's
//! sum is unchanged. The hand's average entry is stated nowhere and is not
//! restored. With adoption off the hand's position is in no sum, and an
//! undetermined fill mismatches its coin as a no-algo fill does.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use galata_wire::Side;
use galata_wire::algo_id::AlgoId;
use galata_wire::exec::window::{StrategyFill, StrategyPosition};
use rust_decimal::Decimal;

/// One fill as galata-exec reads it, from the venue or the account window.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FillIn {
    /// The coin.
    pub coin: String,
    /// Its side.
    pub side: Side,
    /// How much.
    pub size: Decimal,
    /// At what price.
    pub price: Decimal,
    /// The venue's order id.
    pub order_id: String,
    /// The order's client id, where known.
    pub cloid: Option<String>,
    /// The venue's trade id.
    pub trade_id: String,
    /// When, in ms.
    pub time_ms: u64,
    /// Its fee.
    pub fee: Option<Decimal>,
}

/// A position and its average entry.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Held {
    /// Signed size.
    pub size: Decimal,
    /// Average entry of what is held.
    pub entry: Decimal,
}

impl Held {
    /// Take a fill of `signed` size at `price`.
    fn take(&mut self, signed: Decimal, price: Decimal) {
        let before = self.size;
        let after = before + signed;
        if before.is_zero() || before.is_sign_positive() == signed.is_sign_positive() {
            // Opening or adding: the average moves.
            let total = before.abs() + signed.abs();
            if !total.is_zero() {
                self.entry = (before.abs() * self.entry + signed.abs() * price) / total;
            }
        } else if after.is_zero() {
            self.entry = Decimal::ZERO;
        } else if after.is_sign_positive() != before.is_sign_positive() {
            // Through zero: what remains was opened at this price.
            self.entry = price;
        }
        self.size = after;
    }
}

/// The strategy no algo placed: what a hand order on the account is held
/// under.
pub const NO_ALGO: &str = "";

/// How long a coin's strategies and the venue's position may disagree before
/// the coin is mismatched: the time a fill and the position it made take to
/// both arrive.
pub const SETTLE_MS: u64 = 5_000;

/// **What the venue says of whose an order is**, asked by its order id.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Owner {
    /// The order bears this client id.
    Cloid(String),
    /// The venue states the order, and it bears no client id: a hand order.
    Hand,
    /// The venue did not answer, or does not know the order yet.
    Unanswered,
}

/// How long after an undetermined fill the venue is first asked again.
pub const ASK_FIRST_MS: u64 = 2_000;

/// The longest wait between two asks: each wait is twice the one before.
pub const ASK_MOST_MS: u64 = 30_000;

/// How long the venue is asked before a fill is called no algo's.
pub const ASK_FOR_MS: u64 = 600_000;

/// How many orders are asked for at one tick, the oldest first.
pub const ASKS_A_TICK: usize = 4;

/// How many orders' fills taken with no owner a window remembers, so a
/// client id learnt later can still move them.
pub const UNOWNED_KEPT: usize = 256;

/// The fills of one order taken with no owner.
#[derive(Debug, Clone)]
struct Unowned {
    /// As they would have been published.
    fills: Vec<StrategyFill>,
    /// Whether the venue has yet to state whose the order is.
    undetermined: bool,
    /// The first fill's time, in ms.
    since_ms: u64,
    /// When the venue is next asked, and the wait before the ask after.
    next_ask_ms: u64,
    wait_ms: u64,
    /// The strategy that owns the order's coin, where one did when it was
    /// taken: its fills are under that strategy, not the hand's.
    owner: Option<String>,
}

/// **One account's window.**
#[derive(Debug, Clone, Default)]
pub struct Window {
    /// By strategy (or [`NO_ALGO`]), by coin.
    held: BTreeMap<String, BTreeMap<String, Held>>,
    seen: HashSet<String>,
    /// Each order's client id, by the venue's order id.
    cloid_of: HashMap<String, String>,
    /// Whether the history has been rebuilt since the start.
    pub rebuilt: bool,
    /// Coins whose strategies do not sum to the venue's position.
    pub mismatched: BTreeSet<String>,
    /// The venue's positions as last stated, by coin; none before the first.
    venue: Option<BTreeMap<String, Decimal>>,
    /// Since when each coin's strategies have not summed to the venue's.
    differs: BTreeMap<String, u64>,
    /// The coins of no algo's fills seen, with when.
    pub no_algo: BTreeMap<String, u64>,
    /// When the account window last delivered, in ms.
    pub last_frame_ms: Option<u64>,
    /// **A shared account's position at start**, by coin, and the venue's
    /// time of it. `None` on an algo account, whose history is rebuilt.
    baseline: Option<Baseline>,
    /// How long a coin may differ before the difference is adopted as the
    /// hand's, in ms; zero never adopts, and no algo's fills then mismatch
    /// their coin as they always did.
    adopt_after_ms: u64,
    /// What was adopted as the hand's and no stated fill accounts for, by
    /// coin, signed.
    adopted: BTreeMap<String, Decimal>,
    /// Each adoption since the start, oldest first, the newest
    /// [`ADOPTIONS_KEPT`].
    pub adoptions: Vec<Adoption>,
    /// On an algo account, the fills taken with no owner, by the venue's
    /// order id, and the order they were first taken in: the newest
    /// [`UNOWNED_KEPT`] orders, an undetermined one never dropped.
    unowned: BTreeMap<String, Unowned>,
    unowned_order: VecDeque<String>,
    /// **Each owned ticker's strategy** (`resync-algo-to-venue`): the
    /// instruments exactly one algo of the account has in its scope. Empty
    /// on a shared account.
    owners: BTreeMap<String, String>,
    /// The venue's entry price of each coin it holds, as last stated.
    venue_entry: BTreeMap<String, Decimal>,
    /// When each owned coin's position was last made the venue's: a fill
    /// from then or before is already in it.
    owner_adopted: BTreeMap<String, u64>,
    /// By strategy, each coin resynced and when it last was, in ms.
    resynced: BTreeMap<String, BTreeMap<String, u64>>,
    /// Each resync since the start, oldest first, the newest
    /// [`RESYNCS_KEPT`].
    pub resyncs: Vec<Resync>,
    /// The strategies whose positions changed by other than a fill handed
    /// back to the caller, until [`Window::take_changed`].
    changed: BTreeSet<String>,
}

/// One resync: a strategy's position in a coin it owns brought to the
/// venue's, by a fill no algo placed or by an adoption.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Resync {
    /// The strategy.
    pub strategy: String,
    /// The coin.
    pub coin: String,
    /// When, in ms.
    pub at_ms: u64,
    /// What made it: [`BY_FILL`] or [`BY_ADOPTION`].
    pub by: &'static str,
}

/// A resync made by a fill no algo placed.
pub const BY_FILL: &str = "fill";

/// A resync made by taking the venue's position, or the hand's holding.
pub const BY_ADOPTION: &str = "adoption";

/// How many resyncs a window remembers.
pub const RESYNCS_KEPT: usize = 32;

/// One adoption: a coin's difference taken as the hand's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Adoption {
    /// The coin.
    pub coin: String,
    /// When, in ms.
    pub at_ms: u64,
}

/// How many adoptions a window remembers.
pub const ADOPTIONS_KEPT: usize = 32;

/// What a shared account held when galata-exec started.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Baseline {
    /// Signed size, by coin; a coin left out was flat.
    held: BTreeMap<String, Decimal>,
    /// The venue's time of that statement, in ms: a fill at or before it is
    /// already in `held`.
    at_ms: u64,
}

impl Window {
    /// **A shared account's window**, from the venue's positions at start:
    /// rebuilt at once, with no history read (`strategy-window`, "A shared
    /// account needs no rebuilt history").
    pub fn shared(held: BTreeMap<String, Decimal>, at_ms: u64) -> Window {
        Window {
            baseline: Some(Baseline { held, at_ms }),
            rebuilt: true,
            ..Window::default()
        }
    }

    /// A shared account's window whose position at start could not be read:
    /// not rebuilt, so no order is taken, until [`Window::record`] is given
    /// one.
    pub fn shared_unrecorded() -> Window {
        Window {
            baseline: Some(Baseline::default()),
            ..Window::default()
        }
    }

    /// Record a shared account's position, as [`Window::shared`] would: what
    /// a window that could not be recorded at start is given once it can.
    pub fn record(&mut self, held: BTreeMap<String, Decimal>, at_ms: u64) {
        *self = Window {
            cloid_of: std::mem::take(&mut self.cloid_of),
            last_frame_ms: self.last_frame_ms,
            ..Window::shared(held, at_ms)
        };
    }

    /// **An algo account's window that adopts** what the venue holds beyond
    /// its strategies as the hand's, once it has differed for
    /// `adopt_after_ms`; zero is [`Window::default`], which never does.
    pub fn adopting(adopt_after_ms: u64) -> Window {
        Window {
            adopt_after_ms,
            ..Window::default()
        }
    }

    /// Whether this window adopts: an algo account's with a grace set.
    fn adopts(&self) -> bool {
        self.adopt_after_ms > 0 && self.baseline.is_none()
    }

    /// **The hand's position in each coin** on an adopting algo account: no
    /// algo's stated fills and what was adopted. Empty anywhere else.
    pub fn hand(&self) -> BTreeMap<String, Decimal> {
        if !self.adopts() {
            return BTreeMap::new();
        }
        let mut hand = self.adopted.clone();
        for (coin, h) in self.held.get(NO_ALGO).into_iter().flatten() {
            *hand.entry(coin.clone()).or_default() += h.size;
        }
        hand.retain(|_, size| !size.is_zero());
        hand
    }

    /// Whether this is a shared account's window.
    pub fn is_shared(&self) -> bool {
        self.baseline.is_some()
    }

    /// The strategy that owns `coin`, where one algo does.
    fn owner_of(&self, coin: &str) -> Option<&String> {
        self.owners.get(galata_wire::ownership::ticker_of(coin))
    }

    /// **Each owned ticker's strategy, as the algos' records now stand**
    /// ([`galata_wire::ownership::owned`]). A shared account owns nothing.
    /// What the hand holds in a coin that is now owned is the owner's from
    /// here on, at the venue's entry where it states one: a resync.
    pub fn set_owners(&mut self, owners: BTreeMap<String, String>, now_ms: u64) {
        if self.baseline.is_some() || self.owners == owners {
            return;
        }
        self.owners = owners;
        // Fills remembered with no owner, in a coin that now has one, are
        // under it from here on.
        let owned: Vec<(String, String)> = self
            .unowned
            .iter()
            .filter(|(_, o)| o.owner.is_none())
            .filter_map(|(id, o)| {
                let owner = self.owner_of(&o.fills.first()?.coin)?;
                Some((id.clone(), owner.clone()))
            })
            .collect();
        for (id, owner) in owned {
            if let Some(order) = self.unowned.get_mut(&id) {
                order.owner = Some(owner);
            }
        }
        let coins: BTreeSet<String> = self
            .held
            .get(NO_ALGO)
            .into_iter()
            .flatten()
            .map(|(coin, _)| coin.clone())
            .chain(self.adopted.keys().cloned())
            .collect();
        for coin in coins {
            let Some(owner) = self.owner_of(&coin).cloned() else {
                continue;
            };
            let stated = self
                .held
                .get_mut(NO_ALGO)
                .and_then(|coins| coins.remove(&coin))
                .unwrap_or_default();
            let size = stated.size + self.adopted.remove(&coin).unwrap_or_default();
            self.no_algo.remove(&coin);
            if size.is_zero() {
                continue;
            }
            let price = self
                .venue_entry
                .get(&coin)
                .copied()
                .filter(|p| !p.is_zero())
                .unwrap_or(stated.entry);
            self.held
                .entry(owner.clone())
                .or_default()
                .entry(coin.clone())
                .or_default()
                .take(size, price);
            self.resync(&owner, &coin, now_ms, BY_ADOPTION);
        }
    }

    /// **State a resync** of `strategy`'s `coin`: its positions are to be
    /// published again, and, once the window is rebuilt, the coin is named
    /// as resynced at a time later than any it was named at before.
    fn resync(&mut self, strategy: &str, coin: &str, at_ms: u64, by: &'static str) {
        self.changed.insert(strategy.to_string());
        if !self.rebuilt {
            return;
        }
        let last = self
            .resynced
            .entry(strategy.to_string())
            .or_default()
            .entry(coin.to_string())
            .or_insert(0);
        *last = at_ms.max(*last + 1);
        let at_ms = *last;
        tracing::warn!(strategy, coin, by, at_ms, "resynced to the venue");
        self.resyncs.push(Resync {
            strategy: strategy.to_string(),
            coin: coin.to_string(),
            at_ms,
            by,
        });
        let over = self.resyncs.len().saturating_sub(RESYNCS_KEPT);
        self.resyncs.drain(..over);
    }

    /// Each coin of `strategy` resynced, and when it last was, in ms.
    pub fn resynced(&self, strategy: &str) -> BTreeMap<String, u64> {
        self.resynced.get(strategy).cloned().unwrap_or_default()
    }

    /// **The strategies whose positions are to be published again**: each
    /// one resynced, or changed by a move, since this was last asked.
    pub fn take_changed(&mut self) -> BTreeSet<String> {
        std::mem::take(&mut self.changed)
    }

    /// The venue's entry price of each coin it holds, as it states them
    /// with its positions: what an owned coin's adoption takes.
    pub fn venue_entries(&mut self, entries: BTreeMap<String, Decimal>) {
        self.venue_entry = entries;
    }

    /// Whether `at_ms` is before a shared account's position was recorded:
    /// a statement from then says nothing about what has happened since.
    pub fn before_baseline(&self, at_ms: u64) -> bool {
        self.baseline.as_ref().is_some_and(|b| at_ms < b.at_ms)
    }

    /// **A shared account's own position in each coin**: what it held at
    /// start and every fill since, whoever placed it. What a client's order
    /// is checked against, and what is reconciled with the venue's.
    pub fn account_positions(&self) -> BTreeMap<String, Decimal> {
        let mut sums = self
            .baseline
            .as_ref()
            .map(|b| b.held.clone())
            .unwrap_or_default();
        for coins in self.held.values() {
            for (coin, h) in coins {
                *sums.entry(coin.clone()).or_default() += h.size;
            }
        }
        sums.retain(|_, size| !size.is_zero());
        sums
    }

    /// Learn an order's client id.
    pub fn learn(&mut self, order_id: &str, cloid: &str) {
        self.cloid_of
            .insert(order_id.to_string(), cloid.to_string());
    }

    /// The client id of an order, where known.
    pub fn cloid_of(&self, order_id: &str) -> Option<&str> {
        self.cloid_of.get(order_id).map(String::as_str)
    }

    /// **Take one fill**, once: the strategy it is, by `strategy_of` its
    /// client id. `None` where it was already taken; the published fill and
    /// its strategy otherwise (`None` for no algo's).
    pub fn take(
        &mut self,
        fill: FillIn,
        strategy_of: impl Fn(&str) -> Option<String>,
    ) -> Option<(Option<String>, StrategyFill)> {
        self.take_as(fill, strategy_of, true)
    }

    /// **Take one fill whose owner the venue did not state**, once: where
    /// its order is still unknown it is undetermined, held with the hand's
    /// and not stated as no algo's, until [`Window::settle`] or
    /// [`Window::settle_hand`] says whose it is.
    pub fn take_unanswered(
        &mut self,
        fill: FillIn,
        strategy_of: impl Fn(&str) -> Option<String>,
    ) -> Option<(Option<String>, StrategyFill)> {
        self.take_as(fill, strategy_of, false)
    }

    fn take_as(
        &mut self,
        fill: FillIn,
        strategy_of: impl Fn(&str) -> Option<String>,
        answered: bool,
    ) -> Option<(Option<String>, StrategyFill)> {
        if !self.seen.insert(fill.trade_id.clone()) {
            return None;
        }
        // A shared account's fill at or before its position was recorded is
        // already in that position: counting it would count it twice.
        if self
            .baseline
            .as_ref()
            .is_some_and(|b| fill.time_ms <= b.at_ms)
        {
            return None;
        }
        let cloid = fill
            .cloid
            .clone()
            .or_else(|| self.cloid_of(&fill.order_id).map(str::to_string));
        if let Some(c) = &cloid {
            self.learn(&fill.order_id, c);
        }
        let strategy = cloid.as_deref().and_then(&strategy_of);
        let signed = match fill.side {
            Side::Bid => fill.size,
            Side::Ask => -fill.size,
        };
        // In a coin one algo owns, a fill no algo placed is the owner's.
        let owner = match &strategy {
            None => self.owner_of(&fill.coin).cloned(),
            Some(_) => None,
        };
        // An owned coin's position was made the venue's at its last
        // adoption: a fill from then or before is already in it.
        let adopted_since = self.owner_of(&fill.coin).is_some()
            && self
                .owner_adopted
                .get(&fill.coin)
                .is_some_and(|at| fill.time_ms <= *at);
        if adopted_since && strategy.is_none() {
            return None;
        }
        let key = strategy
            .clone()
            .or_else(|| owner.clone())
            .unwrap_or_else(|| NO_ALGO.to_string());
        if !adopted_since {
            self.held
                .entry(key)
                .or_default()
                .entry(fill.coin.clone())
                .or_default()
                .take(signed, fill.price);
        }
        let published = StrategyFill {
            coin: fill.coin,
            side: fill.side,
            size: fill.size,
            price: fill.price,
            cloid: cloid.clone().unwrap_or_default(),
            order_id: fill.order_id,
            trade_id: fill.trade_id,
            time_ms: fill.time_ms,
            fee: fill.fee,
        };
        // On a shared account a fill placed by hand is the owner's own
        // trading: nothing to state, and no mismatch.
        if strategy.is_none() && self.baseline.is_none() {
            // An order with no client id known may yet be learnt to be an
            // algo's: its fills are remembered. One whose client id names
            // no algo is no algo's for good.
            let undetermined =
                cloid.is_none() && self.remember(&published, answered, owner.clone());
            match &owner {
                // The owner's own order, for all that is known yet: a
                // resync only once it is known to be no algo's.
                Some(_) if undetermined => {}
                Some(owner) => {
                    self.resync(owner, &published.coin, published.time_ms, BY_FILL);
                }
                None if undetermined => {}
                None => {
                    self.no_algo
                        .insert(published.coin.clone(), published.time_ms);
                }
            }
        }
        Some((strategy.or(owner), published))
    }

    /// Remember a fill taken with no client id known, under its order.
    /// Whether the order is undetermined: an order stays what it was first
    /// taken as until it is settled, so one ask serves all its fills.
    fn remember(&mut self, fill: &StrategyFill, answered: bool, owner: Option<String>) -> bool {
        if !self.unowned.contains_key(&fill.order_id) {
            self.unowned_order.push_back(fill.order_id.clone());
            self.unowned.insert(
                fill.order_id.clone(),
                Unowned {
                    fills: Vec::new(),
                    undetermined: !answered,
                    since_ms: fill.time_ms,
                    next_ask_ms: fill.time_ms + ASK_FIRST_MS,
                    wait_ms: ASK_FIRST_MS,
                    owner,
                },
            );
        }
        let order = self.unowned.get_mut(&fill.order_id).expect("just kept");
        order.fills.push(fill.clone());
        let undetermined = order.undetermined;
        // The oldest settled orders go first; an undetermined one is kept.
        while self.unowned.len() > UNOWNED_KEPT {
            let Some(at) = self
                .unowned_order
                .iter()
                .position(|id| self.unowned.get(id).is_some_and(|o| !o.undetermined))
            else {
                break;
            };
            if let Some(id) = self.unowned_order.remove(at) {
                self.unowned.remove(&id);
            }
        }
        undetermined
    }

    /// Whether `order_id` has fills held as undetermined.
    pub fn is_undetermined(&self, order_id: &str) -> bool {
        self.unowned.get(order_id).is_some_and(|o| o.undetermined)
    }

    /// **The coins holding an undetermined fill**, each with its oldest
    /// one's time, in ms.
    pub fn undetermined(&self) -> BTreeMap<String, u64> {
        let mut coins: BTreeMap<String, u64> = BTreeMap::new();
        for order in self.unowned.values().filter(|o| o.undetermined) {
            for fill in &order.fills {
                let since = coins.entry(fill.coin.clone()).or_insert(fill.time_ms);
                *since = (*since).min(fill.time_ms);
            }
        }
        coins
    }

    /// **The orders to ask the venue for now**: undetermined ones whose wait
    /// has passed, the oldest first, at most [`ASKS_A_TICK`].
    pub fn due(&self, now_ms: u64) -> Vec<String> {
        let mut due: Vec<(&String, &Unowned)> = self
            .unowned
            .iter()
            .filter(|(_, o)| o.undetermined && o.next_ask_ms <= now_ms)
            .collect();
        due.sort_by_key(|(id, o)| (o.since_ms, (*id).clone()));
        due.into_iter()
            .take(ASKS_A_TICK)
            .map(|(id, _)| id.clone())
            .collect()
    }

    /// When the venue is next due to be asked for any order, in ms.
    pub fn next_ask_ms(&self) -> Option<u64> {
        self.unowned
            .values()
            .filter(|o| o.undetermined)
            .map(|o| o.next_ask_ms)
            .min()
    }

    /// The venue was asked for `order_id` at `now_ms` and did not answer:
    /// the next ask waits twice as long, [`ASK_MOST_MS`] at most.
    pub fn asked(&mut self, order_id: &str, now_ms: u64) {
        if let Some(order) = self.unowned.get_mut(order_id) {
            order.wait_ms = (order.wait_ms * 2).min(ASK_MOST_MS);
            order.next_ask_ms = now_ms + order.wait_ms;
        }
    }

    /// State an order's fills as no algo's, each coin at its newest fill.
    fn stamp_no_algo(&mut self, order_id: &str) {
        let Some(order) = self.unowned.get_mut(order_id) else {
            return;
        };
        let was_undetermined = order.undetermined;
        order.undetermined = false;
        if let Some(owner) = order.owner.clone() {
            // Under its coin's owner already: known now to be no algo's,
            // it is a resync, stated once.
            let fills: Vec<(String, u64)> = order
                .fills
                .iter()
                .map(|f| (f.coin.clone(), f.time_ms))
                .collect();
            if was_undetermined {
                for (coin, at_ms) in fills {
                    self.resync(&owner, &coin, at_ms, BY_FILL);
                }
            }
            return;
        }
        for fill in &order.fills {
            let at = self
                .no_algo
                .entry(fill.coin.clone())
                .or_insert(fill.time_ms);
            *at = (*at).max(fill.time_ms);
        }
    }

    /// **The venue states that `order_id` bears no client id**: its fills
    /// are no algo's, and the hand's position keeps them.
    pub fn settle_hand(&mut self, order_id: &str) {
        self.stamp_no_algo(order_id);
    }

    /// **Give up asking** for each order undetermined for [`ASK_FOR_MS`]:
    /// its fills are stated as no algo's, and stay remembered, so a client
    /// id learnt later still moves them. The orders given up on.
    pub fn expire(&mut self, now_ms: u64) -> Vec<String> {
        let old: Vec<String> = self
            .unowned
            .iter()
            .filter(|(_, o)| o.undetermined && now_ms.saturating_sub(o.since_ms) >= ASK_FOR_MS)
            .map(|(id, _)| id.clone())
            .collect();
        for id in &old {
            self.stamp_no_algo(id);
        }
        old
    }

    /// **Learn an order's client id, and move what it explains**: where the
    /// client id is an algo's, each fill of the order held as undetermined
    /// or as no algo's leaves the hand's position at its own price and is
    /// taken by the strategy. The strategy and the fills to publish to it,
    /// each once: an order is moved once and then forgotten here. Where the
    /// client id is no algo's, an undetermined order's fills are no algo's.
    pub fn settle(
        &mut self,
        order_id: &str,
        cloid: &str,
        strategy_of: impl Fn(&str) -> Option<String>,
    ) -> Option<(String, Vec<StrategyFill>)> {
        self.learn(order_id, cloid);
        if !self.unowned.contains_key(order_id) {
            return None;
        }
        let Some(strategy) = strategy_of(cloid) else {
            // The venue has spoken, and it is no algo's: nothing more to learn.
            self.stamp_no_algo(order_id);
            self.forget(order_id);
            return None;
        };
        let order = self.unowned.remove(order_id)?;
        self.unowned_order.retain(|id| id != order_id);
        // Where its coin has an owner the fills are under that strategy,
        // not the hand's. The owner's own order: they are where they
        // belong, and it was no resync.
        let from = order.owner.clone().unwrap_or_else(|| NO_ALGO.to_string());
        if from == strategy {
            return None;
        }
        if order.owner.is_some() {
            self.changed.insert(from.clone());
        }
        let mut moved = Vec::new();
        for mut fill in order.fills {
            let signed = match fill.side {
                Side::Bid => fill.size,
                Side::Ask => -fill.size,
            };
            self.held
                .entry(from.clone())
                .or_default()
                .entry(fill.coin.clone())
                .or_default()
                .take(-signed, fill.price);
            self.held
                .entry(strategy.clone())
                .or_default()
                .entry(fill.coin.clone())
                .or_default()
                .take(signed, fill.price);
            fill.cloid = cloid.to_string();
            moved.push(fill);
        }
        // A coin stated as no algo's on these fills' word is stated on what
        // is left of that kind, or no longer.
        for fill in &moved {
            if self.no_algo.get(&fill.coin) != Some(&fill.time_ms) {
                continue;
            }
            let left = self
                .unowned
                .values()
                .filter(|o| !o.undetermined)
                .flat_map(|o| &o.fills)
                .filter(|f| f.coin == fill.coin)
                .map(|f| f.time_ms)
                .max();
            match left {
                Some(at) => self.no_algo.insert(fill.coin.clone(), at),
                None => self.no_algo.remove(&fill.coin),
            };
        }
        Some((strategy, moved))
    }

    /// Forget an order's remembered fills: nothing can move them any more.
    fn forget(&mut self, order_id: &str) {
        self.unowned.remove(order_id);
        self.unowned_order.retain(|id| id != order_id);
    }

    /// A strategy's positions, none where flat.
    pub fn positions(&self, strategy: &str) -> Vec<StrategyPosition> {
        self.held
            .get(strategy)
            .into_iter()
            .flatten()
            .filter(|(_, h)| !h.size.is_zero())
            .map(|(coin, h)| StrategyPosition {
                coin: coin.clone(),
                size: h.size.normalize(),
                entry_price: h.entry.round_dp(8).normalize(),
            })
            .collect()
    }

    /// Every strategy holding or having held a position.
    pub fn strategies(&self) -> Vec<String> {
        self.held
            .keys()
            .filter(|s| s.as_str() != NO_ALGO)
            .cloned()
            .collect()
    }

    /// **The venue's positions, stated**: kept, and reconciled with.
    /// Whether the mismatched set changed.
    pub fn venue_holds(&mut self, venue: BTreeMap<String, Decimal>, now_ms: u64) -> bool {
        self.venue = Some(venue);
        self.reconcile(now_ms)
    }

    /// **Reconcile with the venue's positions as last stated** by coin: a
    /// coin is mismatched once its strategies' sizes have not summed to the
    /// venue's for [`SETTLE_MS`], and no longer as soon as they do. No
    /// algo's fills are left out of the sum, unless the window adopts: then
    /// the hand's position is in it, and a coin that has differed for the
    /// grace has its difference adopted. Called at each statement of the
    /// venue's positions, after each fill and on a tick. Whether the set
    /// changed.
    pub fn reconcile(&mut self, now_ms: u64) -> bool {
        let Some(venue) = self.venue.clone() else {
            return false;
        };
        let adopts = self.adopts();
        let mut sums: BTreeMap<String, Decimal> =
            if adopts { self.hand() } else { BTreeMap::new() };
        if self.baseline.is_some() {
            // A shared account: its position at start and every fill since,
            // whoever placed it, against the venue's.
            sums = self.account_positions();
        }
        for (strategy, coins) in &self.held {
            if self.baseline.is_some() {
                break;
            }
            for (coin, h) in coins {
                // No algo's fills move the venue's position and no
                // strategy's: a coin with any is mismatched until a hand
                // order undoes it.
                if strategy.as_str() != NO_ALGO {
                    *sums.entry(coin.clone()).or_default() += h.size;
                }
            }
        }
        let coins: BTreeSet<&String> = sums.keys().chain(venue.keys()).collect();
        let mut differs: BTreeMap<String, u64> = coins
            .into_iter()
            .filter(|c| {
                sums.get(*c).copied().unwrap_or_default()
                    != venue.get(*c).copied().unwrap_or_default()
            })
            .map(|c| (c.clone(), self.differs.get(c).copied().unwrap_or(now_ms)))
            .collect();
        if adopts {
            // What has differed for the grace is the hand's from now on.
            let due: Vec<String> = differs
                .iter()
                .filter(|(_, since)| now_ms.saturating_sub(**since) >= self.adopt_after_ms)
                .map(|(c, _)| c.clone())
                .collect();
            for coin in due {
                let difference = venue.get(&coin).copied().unwrap_or_default()
                    - sums.get(&coin).copied().unwrap_or_default();
                if let Some(owner) = self.owner_of(&coin).cloned() {
                    // An owned coin: its strategy's position is the
                    // venue's from now on, size and entry.
                    let entry = self.venue_entry.get(&coin).copied();
                    let held = self
                        .held
                        .entry(owner.clone())
                        .or_default()
                        .entry(coin.clone())
                        .or_default();
                    held.size += difference;
                    held.entry = if held.size.is_zero() {
                        Decimal::ZERO
                    } else {
                        entry.filter(|p| !p.is_zero()).unwrap_or(held.entry)
                    };
                    self.owner_adopted.insert(coin.clone(), now_ms);
                    differs.remove(&coin);
                    self.resync(&owner, &coin, now_ms, BY_ADOPTION);
                    continue;
                }
                let adopted = self.adopted.entry(coin.clone()).or_default();
                *adopted += difference;
                if adopted.is_zero() {
                    self.adopted.remove(&coin);
                }
                differs.remove(&coin);
                self.adoptions.push(Adoption {
                    coin,
                    at_ms: now_ms,
                });
            }
            let over = self.adoptions.len().saturating_sub(ADOPTIONS_KEPT);
            self.adoptions.drain(..over);
        }
        let mismatched: BTreeSet<String> = differs
            .iter()
            .filter(|(_, since)| now_ms.saturating_sub(**since) >= SETTLE_MS)
            .map(|(c, _)| c.clone())
            .collect();
        self.differs = differs;
        let changed = mismatched != self.mismatched;
        self.mismatched = mismatched;
        changed
    }
}

/// The strategy an algo client id names, by its number.
pub fn strategy_by_number(
    numbers: &BTreeMap<String, u16>,
) -> impl Fn(&str) -> Option<String> + use<> {
    let by: BTreeMap<u16, String> = numbers.iter().map(|(s, n)| (*n, s.clone())).collect();
    move |cloid| {
        let id = AlgoId::decode(cloid)?;
        by.get(&id.number).cloned()
    }
}

/// The fills the venue keeps for an address: its most recent 10,000.
pub const VENUE_FILLS_KEPT: usize = 10_000;

/// A venue fill (`userFillsByTime`) as galata-exec reads it.
pub fn venue_fill(f: &serde_json::Value) -> Option<FillIn> {
    Some(FillIn {
        coin: f["coin"].as_str()?.to_string(),
        side: match f["side"].as_str()? {
            "B" => Side::Bid,
            "A" => Side::Ask,
            _ => return None,
        },
        size: f["sz"].as_str()?.parse().ok()?,
        price: f["px"].as_str()?.parse().ok()?,
        order_id: f["oid"].as_u64()?.to_string(),
        cloid: f["cloid"].as_str().map(str::to_string),
        trade_id: f["tid"].as_u64()?.to_string(),
        time_ms: f["time"].as_u64()?,
        fee: f["fee"].as_str().and_then(|x| x.parse().ok()),
    })
}

/// **Rebuild from the venue's own history of `sub`** since `from_ms` (0, its
/// whole history), oldest first, paged by time. Refused, leaving the window unbuilt, when the history reaches
/// what the venue keeps: older fills are no longer the venue's to give.
pub async fn rebuild<V: crate::venue::Venue>(
    venue: &V,
    sub: crate::sign::Address,
    window: &mut Window,
    strategy_of: impl Fn(&str) -> Option<String>,
    from_ms: u64,
) -> Result<usize, String> {
    let mut from = from_ms;
    let mut taken = 0usize;
    loop {
        let page = venue
            .info(serde_json::json!({
                "type": "userFillsByTime", "user": sub.text(),
                "startTime": from, "aggregateByTime": false,
            }))
            .await
            .map_err(|e| e.to_string())?;
        let mut fills: Vec<FillIn> = page
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(venue_fill)
            .collect();
        fills.sort_by_key(|f| (f.time_ms, f.trade_id.clone()));
        let n = fills.len();
        let last = fills.last().map(|f| f.time_ms);
        for f in fills {
            if window.take(f, &strategy_of).is_some() {
                taken += 1;
            }
        }
        if taken >= VENUE_FILLS_KEPT {
            window.rebuilt = false;
            return Err(format!(
                "the account has {taken} fills or more, all the venue keeps: its history \
                 is no longer the venue's to give, and the window is not rebuilt"
            ));
        }
        match last {
            Some(t) if n >= 2_000 => from = t + 1,
            _ => break,
        }
    }
    window.rebuilt = true;
    Ok(taken)
}

/// **A shared account's positions as the venue states them now**
/// (`clearinghouseState`), on every dex `assets` lists, and the venue's time
/// of the statement: the baseline of [`Window::shared`]. Where the venue
/// states no time, `now_ms`.
pub async fn baseline<V: crate::venue::Venue>(
    venue: &V,
    account: crate::sign::Address,
    assets: &crate::exec::Assets,
    now_ms: u64,
) -> Result<(BTreeMap<String, Decimal>, u64), String> {
    let mut held = BTreeMap::new();
    let mut at_ms = 0;
    for dex in assets.dexes() {
        let mut ask = serde_json::json!({"type": "clearinghouseState", "user": account.text()});
        if !dex.is_empty() {
            ask["dex"] = serde_json::json!(dex);
        }
        let state = venue.info(ask).await.map_err(|e| e.to_string())?;
        let positions = state["assetPositions"].as_array().ok_or_else(|| {
            "the venue stated no positions: the account's position is not recorded".to_string()
        })?;
        for p in positions {
            let coin = p["position"]["coin"].as_str();
            let size = p["position"]["szi"]
                .as_str()
                .and_then(|s| s.parse::<Decimal>().ok());
            let (Some(coin), Some(size)) = (coin, size) else {
                return Err("the venue stated a position with no coin or size".into());
            };
            if !size.is_zero() {
                held.insert(coin.to_string(), size);
            }
        }
        at_ms = at_ms.max(state["time"].as_u64().unwrap_or(0));
    }
    Ok((held, if at_ms == 0 { now_ms } else { at_ms }))
}

/// **A fill from the account window**, as galata-exec reads it.
pub fn account_fill(f: &galata_wire::Fill) -> FillIn {
    FillIn {
        coin: crate::exec::Assets::coin(&f.market, f.dex.as_deref()),
        side: f.side,
        size: f.size,
        price: f.price,
        order_id: f.order_id.clone(),
        cloid: None,
        trade_id: f.trade_id.clone(),
        time_ms: 0,
        fee: f.fee,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    fn d(s: &str) -> Decimal {
        Decimal::from_str(s).unwrap()
    }

    fn fill(tid: &str, cloid: Option<&str>, side: Side, size: &str, price: &str) -> FillIn {
        FillIn {
            coin: "BTC".into(),
            side,
            size: d(size),
            price: d(price),
            order_id: format!("o{tid}"),
            cloid: cloid.map(str::to_string),
            trade_id: tid.into(),
            time_ms: 1,
            fee: None,
        }
    }

    fn numbers() -> BTreeMap<String, u16> {
        BTreeMap::from([("s1".to_string(), 7), ("s2".to_string(), 8)])
    }

    fn c(n: u16) -> String {
        AlgoId {
            number: n,
            run: 1,
            seq: 1,
        }
        .to_cloid()
    }

    #[test]
    fn two_algos_on_one_coin_each_hold_their_own_and_the_venue_their_sum() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "2", "90000"), &of)
            .unwrap();
        w.take(fill("2", Some(&c(8)), Side::Ask, "1.5", "91000"), &of)
            .unwrap();
        assert_eq!(w.positions("s1")[0].size, d("2"));
        assert_eq!(w.positions("s2")[0].size, d("-1.5"));
        let venue = BTreeMap::from([("BTC".to_string(), d("0.5"))]);
        w.venue_holds(venue, 0);
        w.reconcile(SETTLE_MS);
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_fill_is_taken_once_and_its_strategy_found_through_its_order() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        w.learn("o1", &c(7));
        let (strategy, published) = w.take(fill("1", None, Side::Bid, "1", "100"), &of).unwrap();
        assert_eq!(strategy.as_deref(), Some("s1"));
        assert_eq!(published.cloid, c(7));
        assert!(
            w.take(fill("1", None, Side::Bid, "1", "100"), &of)
                .is_none()
        );
        assert_eq!(w.positions("s1")[0].size, d("1"));
    }

    #[test]
    fn the_average_entry_is_the_strategys_own() {
        let mut w = Window::default();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "1", "100"), &of);
        w.take(fill("2", Some(&c(7)), Side::Bid, "1", "200"), &of);
        assert_eq!(w.positions("s1")[0].entry_price, d("150"));
        w.take(fill("3", Some(&c(7)), Side::Ask, "1", "300"), &of);
        assert_eq!(
            w.positions("s1")[0].entry_price,
            d("150"),
            "a reduction keeps it"
        );
        w.take(fill("4", Some(&c(7)), Side::Ask, "3", "250"), &of);
        let p = &w.positions("s1")[0];
        assert_eq!((p.size, p.entry_price), (d("-2"), d("250")), "through zero");
        w.take(fill("5", Some(&c(7)), Side::Bid, "2", "1"), &of);
        assert!(w.positions("s1").is_empty(), "flat");
    }

    #[tokio::test]
    async fn a_rebuild_takes_the_venues_history_once_and_refuses_beyond_what_it_keeps() {
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "2", "px": "100",
                        "oid": 1, "cloid": c(7), "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "A", "sz": "1", "px": "110",
                        "oid": 2, "cloid": c(8), "tid": 12, "time": 6, "fee": "0.1"}),
                ],
            )
        });
        let mut w = Window::default();
        let n = rebuild(&v, sub, &mut w, strategy_by_number(&numbers()), 0)
            .await
            .unwrap();
        assert_eq!(n, 2);
        assert!(w.rebuilt);
        assert_eq!(w.positions("s1")[0].size, d("2"));
        assert_eq!(w.positions("s2")[0].size, d("-1"));
    }

    #[tokio::test]
    async fn books_started_after_a_hand_close_hold_nothing_and_match_a_flat_venue() {
        // 2026-12-03: s1 short, closed by hand (no client id), the venue flat;
        // the window mismatched until its books were started after it.
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "A", "sz": "1", "px": "100",
                        "oid": 1, "cloid": c(7), "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "101",
                        "oid": 2, "cloid": null, "tid": 12, "time": 6, "fee": "0.1"}),
                ],
            )
        });
        let flat = BTreeMap::new();
        let mut whole = Window::default();
        rebuild(&v, sub, &mut whole, strategy_by_number(&numbers()), 0)
            .await
            .unwrap();
        whole.venue_holds(flat.clone(), 0);
        whole.reconcile(SETTLE_MS);
        assert!(
            whole.mismatched.contains("BTC"),
            "its whole history: mismatched"
        );
        let mut fresh = Window::default();
        let n = rebuild(&v, sub, &mut fresh, strategy_by_number(&numbers()), 7)
            .await
            .unwrap();
        assert_eq!(n, 0, "no fill since its books started");
        assert!(fresh.rebuilt);
        assert!(fresh.positions("s1").is_empty());
        fresh.venue_holds(flat, 0);
        fresh.reconcile(SETTLE_MS);
        assert!(fresh.mismatched.is_empty());
    }

    #[tokio::test]
    async fn rebuilt_over_a_hand_close_in_a_coin_its_algo_owns_the_books_are_flat() {
        // The same history, BTC owned by s1 (`resync-algo-to-venue`): the
        // hand close is s1's, so its whole history matches a flat venue.
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "A", "sz": "1", "px": "100",
                        "oid": 1, "cloid": c(7), "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "101",
                        "oid": 2, "cloid": null, "tid": 12, "time": 6, "fee": "0.1"}),
                ],
            )
        });
        let mut w = Window::adopting(60_000);
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        rebuild(&v, sub, &mut w, strategy_by_number(&numbers()), 0)
            .await
            .unwrap();
        assert!(w.rebuilt);
        assert!(w.positions("s1").is_empty() && w.hand().is_empty());
        assert!(
            w.resyncs.is_empty() && w.resynced("s1").is_empty(),
            "a rebuild states none"
        );
        w.venue_holds(BTreeMap::new(), 0);
        w.reconcile(SETTLE_MS);
        assert!(w.mismatched.is_empty());
        assert!(v.with(|s| s.sent.is_empty()), "nothing sent");
    }

    #[test]
    fn with_adoption_off_a_hand_order_mismatches_its_coin_until_undone() {
        let mut w = Window::adopting(0);
        assert!(w.hand().is_empty(), "nothing is the hand's when it is off");
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take(fill("1", None, Side::Bid, "0.1", "3000"), &of)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.no_algo.contains_key("BTC"));
        assert!(!w.venue_holds(BTreeMap::from([("BTC".to_string(), d("0.1"))]), 0));
        assert!(w.reconcile(SETTLE_MS), "once it has lasted");
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        // Closed by hand: the venue is flat, as its strategies are. Matched
        // again at once, with no wait.
        w.take(fill("2", None, Side::Ask, "0.1", "3000"), &of);
        assert!(w.venue_holds(BTreeMap::new(), SETTLE_MS + 1));
        assert!(w.mismatched.is_empty());
    }

    // --- An adopting algo account: what no algo holds is the hand's.

    /// The adoption grace the tests use.
    const GRACE: u64 = 60_000;

    #[test]
    fn a_stated_hand_fill_moves_the_hands_position_and_is_no_mismatch() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take(fill("1", None, Side::Bid, "0.1", "3000"), &of)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.no_algo.contains_key("BTC"), "still stated as no algo's");
        assert_eq!(w.hand(), holds("0.1"));
        assert!(!w.venue_holds(holds("0.1"), 0));
        assert!(!w.reconcile(GRACE * 2));
        assert!(w.mismatched.is_empty() && w.adoptions.is_empty());
        assert!(w.positions("s1").is_empty(), "no strategy's");
        assert!(w.strategies().is_empty());
    }

    #[test]
    fn an_algo_trading_beside_the_hand_leaves_the_coin_matched() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take(fill("1", None, Side::Bid, "300", "100"), &of);
        w.take(fill("2", Some(&c(7)), Side::Bid, "10", "100"), &of);
        assert!(!w.venue_holds(holds("310"), 0));
        assert!(!w.reconcile(GRACE * 2));
        assert!(w.mismatched.is_empty());
        assert_eq!(w.positions("s1")[0].size, d("10"));
        assert_eq!(w.hand(), holds("300"));
    }

    #[test]
    fn a_move_no_fill_explains_is_mismatched_then_adopted_at_the_grace() {
        // A long held from before the books' start: no fill states it.
        let mut w = Window::adopting(GRACE);
        assert!(!w.venue_holds(holds("300"), 1_000), "not yet: on its way");
        assert!(
            w.reconcile(1_000 + SETTLE_MS),
            "mismatched once it has lasted"
        );
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        assert!(
            !w.reconcile(1_000 + GRACE - 1),
            "and not adopted before the grace"
        );
        assert!(w.hand().is_empty() && w.adoptions.is_empty());
        assert!(w.reconcile(1_000 + GRACE), "adopted: matched");
        assert!(w.mismatched.is_empty());
        assert_eq!(w.hand(), holds("300"));
        assert_eq!(
            w.adoptions,
            [Adoption {
                coin: "BTC".into(),
                at_ms: 1_000 + GRACE
            }]
        );
        // It stands: nothing more is adopted, and no strategy holds it.
        assert!(!w.reconcile(1_000 + GRACE * 10));
        assert_eq!(w.adoptions.len(), 1);
        assert!(w.strategies().is_empty());
        // An algo's order beside it changes its own position only.
        let of = strategy_by_number(&numbers());
        w.take(fill("9", Some(&c(7)), Side::Bid, "10", "100"), &of);
        assert!(!w.venue_holds(holds("310"), 1_000 + GRACE * 11));
        assert_eq!(w.positions("s1")[0].size, d("10"));
        assert_eq!(w.hand(), holds("300"));
    }

    #[test]
    fn the_hands_position_closed_is_adopted_back_to_nothing() {
        let mut w = Window::adopting(GRACE);
        w.venue_holds(holds("300"), 0);
        w.reconcile(GRACE);
        assert_eq!(w.hand(), holds("300"));
        // Closed by hand, and the fill is stated.
        let of = strategy_by_number(&numbers());
        w.take(fill("1", None, Side::Ask, "300", "100"), &of);
        assert!(!w.venue_holds(BTreeMap::new(), GRACE + 1_000));
        assert!(w.hand().is_empty());
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_missed_algo_fill_adopted_returns_to_its_algo_when_it_is_read() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.venue_holds(holds("300"), 0);
        w.reconcile(GRACE);
        // s1 buys 10; the venue states it and the history misses the fill.
        let t = GRACE * 2;
        w.venue_holds(holds("310"), t);
        w.reconcile(t + GRACE);
        assert_eq!(w.hand(), holds("310"), "adopted as the hand's");
        assert!(w.positions("s1").is_empty());
        // The fill is read: s1 takes it, and after the grace the hand's
        // position is what it was.
        let read = t + GRACE * 2;
        w.take(fill("7", Some(&c(7)), Side::Bid, "10", "100"), &of);
        assert!(!w.reconcile(read), "inside the settling time");
        assert!(w.reconcile(read + SETTLE_MS), "mismatched for the grace");
        assert!(w.reconcile(read + GRACE));
        assert!(w.mismatched.is_empty());
        assert_eq!(w.positions("s1")[0].size, d("10"));
        assert_eq!(w.hand(), holds("300"));
        assert_eq!(w.adoptions.len(), 3);
    }

    #[test]
    fn a_shared_account_adopts_nothing() {
        let mut w = Window {
            adopt_after_ms: GRACE,
            ..Window::shared(holds("3"), 1_000)
        };
        w.venue_holds(holds("3.1"), 2_000);
        assert!(w.reconcile(2_000 + SETTLE_MS));
        assert!(!w.reconcile(2_000 + GRACE * 2));
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        assert!(w.hand().is_empty() && w.adoptions.is_empty());
    }

    #[tokio::test]
    async fn a_rebuilt_window_adopts_the_same_position_again_after_the_grace() {
        // Books started at 7: a hand fill since is in the history, the long
        // from before is not.
        let v = crate::standin::Standin::default();
        let sub = crate::sign::Address([0x22; 20]);
        v.with(|s| {
            s.fills.insert(
                sub.text(),
                vec![
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "2", "px": "100",
                        "oid": 1, "cloid": null, "tid": 11, "time": 5, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "101",
                        "oid": 2, "cloid": null, "tid": 12, "time": 8, "fee": "0.1"}),
                    serde_json::json!({"coin": "BTC", "side": "B", "sz": "0.5", "px": "101",
                        "oid": 3, "cloid": c(7), "tid": 13, "time": 9, "fee": "0.1"}),
                ],
            )
        });
        let mut hands = Vec::new();
        for _ in 0..2 {
            // Each start: a new window, the same history, the same venue.
            let mut w = Window::adopting(GRACE);
            rebuild(&v, sub, &mut w, strategy_by_number(&numbers()), 7)
                .await
                .unwrap();
            w.venue_holds(holds("3.5"), 100);
            assert!(w.reconcile(100 + SETTLE_MS), "mismatched until the grace");
            assert!(w.reconcile(100 + GRACE));
            assert!(w.mismatched.is_empty());
            assert_eq!(w.positions("s1")[0].size, d("0.5"));
            hands.push(w.hand());
        }
        assert_eq!(hands, [holds("3"), holds("3")]);
        assert!(v.with(|s| s.sent.is_empty()), "no order sent");
    }

    // --- A shared account: reconciled against its position at start.

    /// A fill at `time_ms`, of a hand order unless `cloid` says otherwise.
    fn at(tid: &str, time_ms: u64, cloid: Option<&str>, side: Side, size: &str) -> FillIn {
        FillIn {
            time_ms,
            ..fill(tid, cloid, side, size, "100")
        }
    }

    fn holds(size: &str) -> BTreeMap<String, Decimal> {
        BTreeMap::from([("BTC".to_string(), d(size))])
    }

    /// No algo and no client: every fill here is as a hand order's is.
    fn nobody(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn a_hand_position_at_start_is_no_mismatch() {
        // +3 BTC opened by hand before galata-exec started.
        let mut w = Window::shared(holds("3"), 1_000);
        assert!(w.rebuilt, "rebuilt with no history read");
        assert!(w.is_shared());
        assert!(!w.venue_holds(holds("3"), 2_000));
        assert!(!w.reconcile(2_000 + SETTLE_MS * 2));
        assert!(w.mismatched.is_empty());
        assert_eq!(w.account_positions(), holds("3"));
    }

    #[test]
    fn a_stated_hand_fill_is_no_mismatch_and_states_no_algo_fill() {
        let mut w = Window::shared(holds("3"), 1_000);
        w.venue_holds(holds("3"), 1_500);
        // An order placed from the desk fills 0.1, and the history states it.
        let (strategy, _) = w
            .take(at("1", 2_000, None, Side::Bid, "0.1"), nobody)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.no_algo.is_empty(), "a hand fill here is the owner's own");
        assert_eq!(w.account_positions(), holds("3.1"));
        assert!(!w.venue_holds(holds("3.1"), 2_300));
        assert!(!w.reconcile(2_300 + SETTLE_MS * 2));
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn an_unstated_move_mismatches_its_coin_and_clears_when_the_fill_arrives() {
        let mut w = Window::shared(holds("3"), 1_000);
        // The venue's position moves by 0.1 and no fill is stated for it.
        assert!(!w.venue_holds(holds("3.1"), 2_000), "not yet: on its way");
        assert!(w.reconcile(2_000 + SETTLE_MS), "once it has lasted");
        assert_eq!(w.mismatched, BTreeSet::from(["BTC".to_string()]));
        // Another coin is untouched by it.
        assert!(!w.mismatched.contains("ETH"));
        // The history catches up: matched again at once, with no wait.
        w.take(at("1", 2_100, None, Side::Bid, "0.1"), nobody);
        assert!(w.reconcile(2_000 + SETTLE_MS + 1));
        assert!(w.mismatched.is_empty());
    }

    #[test]
    fn a_fill_before_the_position_was_recorded_is_not_counted_twice() {
        // The account window is replayed from before the start: a fill from
        // then is already in the position recorded.
        let mut w = Window::shared(holds("3"), 10_000);
        assert!(
            w.take(at("1", 9_000, None, Side::Bid, "1"), nobody)
                .is_none()
        );
        assert!(
            w.take(at("2", 10_000, None, Side::Bid, "1"), nobody)
                .is_none(),
            "at the very time of the statement: in it"
        );
        assert_eq!(w.account_positions(), holds("3"));
        // And a statement from before it says nothing about now.
        assert!(w.before_baseline(9_999));
        assert!(!w.before_baseline(10_000));
        // Handed again later, it is still not taken.
        assert!(
            w.take(at("1", 9_000, None, Side::Bid, "1"), nobody)
                .is_none()
        );
    }

    #[test]
    fn a_clients_fill_and_a_hand_fill_both_move_the_accounts_position() {
        let client = galata_wire::client_id::ClientId::derive(1, "o-1")
            .unwrap()
            .to_cloid();
        let of = |cloid: &str| (cloid == client).then(|| "client-mcp".to_string());
        let mut w = Window::shared(holds("3"), 1_000);
        let (who, published) = w
            .take(at("1", 2_000, Some(&client), Side::Ask, "2"), of)
            .unwrap();
        assert_eq!(who.as_deref(), Some("client-mcp"));
        assert_eq!(published.cloid, client);
        w.take(at("2", 2_001, None, Side::Ask, "1"), of);
        assert!(
            w.account_positions().is_empty(),
            "flat: a coin held is left out"
        );
        assert!(!w.venue_holds(BTreeMap::new(), 2_500));
        assert!(!w.reconcile(2_500 + SETTLE_MS * 2));
    }

    #[test]
    fn a_window_that_could_not_be_recorded_takes_no_order_until_it_is() {
        let mut w = Window::shared_unrecorded();
        assert!(w.is_shared() && !w.rebuilt);
        w.learn("o9", "0xabc");
        w.record(holds("3"), 5_000);
        assert!(w.rebuilt);
        assert_eq!(w.account_positions(), holds("3"));
        assert_eq!(w.cloid_of("o9"), Some("0xabc"), "what it learnt is kept");
    }

    #[tokio::test]
    async fn the_baseline_is_the_venues_positions_on_every_dex_at_the_venues_time() {
        let v = crate::standin::Standin::default();
        let master = crate::sign::Address([0x11; 20]);
        v.with(|s| {
            s.positions.insert(
                master.text(),
                vec![
                    ("BTC".into(), "3".into()),
                    ("ETH".into(), "0.0".into()),
                    ("xyz:XYZ100".into(), "-12.5".into()),
                ],
            );
            s.time_ms = 7_000;
        });
        let assets = crate::exec::Assets::load(&v, &["xyz".to_string()])
            .await
            .unwrap();
        let (held, at_ms) = baseline(&v, master, &assets, 9_999).await.unwrap();
        assert_eq!(at_ms, 7_000, "the venue's time, not ours");
        assert_eq!(
            held,
            BTreeMap::from([
                ("BTC".to_string(), d("3")),
                ("xyz:XYZ100".to_string(), d("-12.5")),
            ]),
            "a flat coin is left out, and the named dex is read"
        );
        // The venue states no time: ours.
        v.with(|s| s.time_ms = 0);
        assert_eq!(baseline(&v, master, &assets, 9_999).await.unwrap().1, 9_999);
        // The venue down: not recorded.
        v.with(|s| s.down = true);
        assert!(baseline(&v, master, &assets, 9_999).await.is_err());
    }

    #[tokio::test]
    async fn an_account_with_more_fills_than_the_venue_returns_still_takes_orders() {
        // Its history is past what the venue keeps: an algo account's window
        // could not be rebuilt from it.
        let v = crate::standin::Standin::default();
        let master = crate::sign::Address([0x11; 20]);
        let many: Vec<serde_json::Value> = (0..VENUE_FILLS_KEPT as u64)
            .map(|i| {
                serde_json::json!({"coin": "BTC", "side": "B", "sz": "1", "px": "100",
                    "oid": i, "cloid": null, "tid": i, "time": i + 1, "fee": "0"})
            })
            .collect();
        v.with(|s| {
            s.fills.insert(master.text(), many);
            s.positions
                .insert(master.text(), vec![("BTC".into(), "3".into())]);
        });
        let mut algo = Window::default();
        assert!(
            rebuild(&v, master, &mut algo, nobody, 0).await.is_err(),
            "an algo account: not rebuilt"
        );
        assert!(!algo.rebuilt);
        // A shared account reads no history at all.
        let assets = crate::exec::Assets::load(&v, &[]).await.unwrap();
        let (held, at_ms) = baseline(&v, master, &assets, 50_000).await.unwrap();
        let shared = Window::shared(held, at_ms);
        assert!(shared.rebuilt, "rebuilt: orders are taken");
        assert_eq!(shared.account_positions(), holds("3"));
    }

    #[test]
    fn a_fill_and_the_position_it_made_may_arrive_apart_in_either_order() {
        // 2026-12-04: the venue's new position arrived before the fill that
        // made it; the coin was called mismatched at once and stayed so
        // until the next statement, and the algo's next order was refused.
        let of = strategy_by_number(&numbers());
        let held = |size: &str| BTreeMap::from([("BTC".to_string(), d(size))]);
        // The position first, then its fill.
        let mut w = Window::default();
        assert!(!w.venue_holds(held("0.1"), 1_000));
        assert!(
            w.mismatched.is_empty(),
            "not yet: it may be a fill on its way"
        );
        w.take(fill("1", Some(&c(7)), Side::Bid, "0.1", "3000"), &of);
        assert!(!w.reconcile(1_200));
        assert!(
            !w.reconcile(1_000 + SETTLE_MS * 2),
            "they agree: never mismatched"
        );
        // The fill first, then its position.
        let mut w = Window::default();
        w.venue_holds(BTreeMap::new(), 0);
        w.take(fill("1", Some(&c(7)), Side::Bid, "0.1", "3000"), &of);
        assert!(!w.reconcile(1_000));
        assert!(!w.venue_holds(held("0.1"), 1_300));
        assert!(!w.reconcile(1_000 + SETTLE_MS * 2));
        // A difference that lasts is a mismatch, and a later one starts its
        // own wait.
        let mut w = Window::default();
        w.venue_holds(held("0.1"), 1_000);
        assert!(!w.reconcile(1_000 + SETTLE_MS - 1));
        assert!(w.reconcile(1_000 + SETTLE_MS));
        assert!(w.mismatched.contains("BTC"));
    }

    // --- A fill whose owner the venue did not state
    //     (`reattribute-unanswered-algo-fills`).

    /// A fill of order `order` in `coin`, with no client id known.
    fn unknown(tid: &str, order: &str, time_ms: u64, coin: &str, side: Side, size: &str) -> FillIn {
        FillIn {
            coin: coin.into(),
            order_id: order.into(),
            time_ms,
            ..fill(tid, None, side, size, "100")
        }
    }

    #[test]
    fn an_unanswered_fill_is_undetermined_held_with_the_hands_and_not_no_algos() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Ask, "2"), &of)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.is_undetermined("o1"));
        assert_eq!(
            w.undetermined(),
            BTreeMap::from([("BTC".to_string(), 1_000)])
        );
        assert!(w.no_algo.is_empty(), "not stated as no algo's");
        assert_eq!(w.hand(), holds("-2"), "held with the hand's");
        // The venue's position is explained: no mismatch, and nothing adopted.
        assert!(!w.venue_holds(holds("-2"), 1_000));
        assert!(!w.reconcile(1_000 + GRACE * 2));
        assert!(w.mismatched.is_empty() && w.adoptions.is_empty());
        // A second fill of the same order is undetermined with it.
        w.take(unknown("2", "o1", 1_500, "BTC", Side::Ask, "1"), &of);
        assert!(w.no_algo.is_empty());
        assert_eq!(w.undetermined()["BTC"], 1_000, "since its oldest");
    }

    #[test]
    fn a_fill_the_venue_called_a_hand_orders_is_no_algos_at_once() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take(unknown("1", "o1", 1_000, "BTC", Side::Bid, "1"), &of);
        assert!(!w.is_undetermined("o1") && w.undetermined().is_empty());
        assert_eq!(w.no_algo, BTreeMap::from([("BTC".to_string(), 1_000)]));
    }

    #[test]
    fn the_venue_answering_none_makes_an_undetermined_fill_no_algos() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Bid, "1"), &of);
        w.settle_hand("o1");
        assert!(w.undetermined().is_empty());
        assert_eq!(w.no_algo, BTreeMap::from([("BTC".to_string(), 1_000)]));
        assert_eq!(w.hand(), holds("1"), "the hand keeps it");
        assert!(
            w.due(u64::MAX).is_empty(),
            "and the venue is not asked again"
        );
    }

    #[test]
    fn an_undetermined_fill_moves_to_its_algo_when_its_order_is_learnt() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        // The hand held 5 before; the algo's sell of 2 is undetermined.
        w.take(unknown("1", "hand", 500, "BTC", Side::Bid, "5"), &of);
        w.take_unanswered(unknown("2", "o2", 1_000, "BTC", Side::Ask, "2"), &of);
        assert_eq!(w.hand(), holds("3"));
        assert!(!w.venue_holds(holds("3"), 1_000));

        let (strategy, moved) = w.settle("o2", &c(7), &of).expect("moved");
        assert_eq!(strategy, "s1");
        assert_eq!(moved.len(), 1);
        assert_eq!(
            (
                moved[0].trade_id.as_str(),
                moved[0].cloid.clone(),
                moved[0].time_ms
            ),
            ("2", c(7), 1_000),
            "published as it happened, under its client id"
        );
        assert_eq!(w.positions("s1")[0].size, d("-2"));
        assert_eq!(w.positions("s1")[0].entry_price, d("100"));
        assert_eq!(w.hand(), holds("5"), "the hand's is what it was");
        assert!(w.undetermined().is_empty());
        assert_eq!(w.no_algo["BTC"], 500, "the hand's own fill is still stated");
        // The venue's sum is unchanged by the move: still matched.
        assert!(!w.reconcile(1_000 + GRACE * 2));
        assert!(w.mismatched.is_empty() && w.adoptions.is_empty());
    }

    #[test]
    fn an_order_learnt_twice_is_moved_once() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Bid, "1"), &of);
        assert!(w.settle("o1", &c(7), &of).is_some());
        assert!(
            w.settle("o1", &c(7), &of).is_none(),
            "the venue, then an update"
        );
        assert_eq!(w.positions("s1")[0].size, d("1"));
        // And the fill itself is never taken again.
        assert!(
            w.take(unknown("1", "o1", 1_000, "BTC", Side::Bid, "1"), &of)
                .is_none()
        );
        assert_eq!(w.positions("s1")[0].size, d("1"));
    }

    #[test]
    fn a_fill_called_no_algos_still_moves_when_its_order_is_learnt_later() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Bid, "1"), &of);
        // Ten minutes of silence: no algo's, and no longer asked for.
        assert!(w.expire(1_000 + ASK_FOR_MS - 1).is_empty());
        assert_eq!(w.expire(1_000 + ASK_FOR_MS), vec!["o1".to_string()]);
        assert!(w.undetermined().is_empty() && w.due(u64::MAX).is_empty());
        assert_eq!(w.no_algo["BTC"], 1_000);
        // An order update names it after all.
        let (strategy, moved) = w.settle("o1", &c(8), &of).expect("moved");
        assert_eq!((strategy.as_str(), moved.len()), ("s2", 1));
        assert!(w.no_algo.is_empty(), "no longer stated as no algo's");
        assert!(w.hand().is_empty());
    }

    #[test]
    fn a_client_id_that_names_no_algo_settles_the_fill_as_no_algos() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Bid, "1"), &of);
        assert!(
            w.settle("o1", &c(99), &of).is_none(),
            "number 99 is no strategy"
        );
        assert!(w.undetermined().is_empty());
        assert_eq!(w.no_algo["BTC"], 1_000);
        assert_eq!(w.hand(), holds("1"));
    }

    #[test]
    fn the_venue_is_asked_again_after_two_seconds_then_twice_as_long_up_to_thirty() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 10_000, "BTC", Side::Bid, "1"), &of);
        assert!(w.due(11_999).is_empty());
        assert_eq!(w.next_ask_ms(), Some(12_000));
        let mut now = 12_000;
        let mut waits = Vec::new();
        for _ in 0..6 {
            assert_eq!(w.due(now), vec!["o1".to_string()]);
            w.asked("o1", now);
            let next = w.next_ask_ms().unwrap();
            waits.push(next - now);
            assert!(w.due(next - 1).is_empty());
            now = next;
        }
        assert_eq!(waits, [4_000, 8_000, 16_000, 30_000, 30_000, 30_000]);
    }

    #[test]
    fn at_most_four_orders_are_asked_for_at_a_tick_the_oldest_first() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        for i in 0..6u64 {
            let (tid, order) = (format!("t{i}"), format!("o{i}"));
            // Taken newest first: the order asked in is by the fill's time.
            w.take_unanswered(
                unknown(&tid, &order, 6_000 - i * 100, "BTC", Side::Bid, "1"),
                &of,
            );
        }
        assert_eq!(ASKS_A_TICK, 4);
        assert_eq!(w.due(60_000), ["o5", "o4", "o3", "o2"]);
    }

    #[test]
    fn settled_orders_are_forgotten_past_what_is_kept_and_an_undetermined_one_never() {
        let mut w = Window::adopting(GRACE);
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("u", "open", 1, "ETH", Side::Bid, "1"), &of);
        for i in 0..(UNOWNED_KEPT as u64 + 10) {
            let (tid, order) = (format!("t{i}"), format!("h{i}"));
            w.take(unknown(&tid, &order, 2 + i, "BTC", Side::Bid, "1"), &of);
        }
        assert_eq!(w.unowned.len(), UNOWNED_KEPT);
        assert!(w.is_undetermined("open"), "the oldest, and still kept");
        assert!(!w.unowned.contains_key("h10") && w.unowned.contains_key("h11"));
        assert_eq!(w.unowned_order.len(), UNOWNED_KEPT);
    }

    #[test]
    fn nothing_is_undetermined_on_a_shared_account() {
        let mut w = Window::shared(holds("1"), 100);
        w.take_unanswered(at("1", 200, None, Side::Bid, "1"), nobody);
        assert!(w.undetermined().is_empty() && w.unowned.is_empty());
        assert!(w.no_algo.is_empty());
    }

    // --- An instrument one algo owns: its strategy follows the venue
    // (`resync-algo-to-venue`).

    /// An adopting window, rebuilt, in which `s1` alone trades BTC.
    fn owned_by_s1() -> Window {
        let mut w = Window::adopting(GRACE);
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        w
    }

    fn s1_holds(w: &Window) -> (Decimal, Decimal) {
        w.positions("s1")
            .first()
            .map(|p| (p.size, p.entry_price))
            .unwrap_or_default()
    }

    #[test]
    fn a_hand_close_in_an_owned_coin_is_the_owners_and_a_resync() {
        // 2026-12-09: a long closed whole by hand left its algo long in its
        // books and the hand short against it, the venue flat.
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "2", "100"), &of);
        assert!(w.resyncs.is_empty(), "the owner's own fill is no resync");
        let (strategy, published) = w
            .take(at("2", 500, None, Side::Ask, "2"), &of)
            .expect("taken once");
        assert_eq!(strategy.as_deref(), Some("s1"), "published to the owner");
        assert_eq!(published.cloid, "", "with no client id");
        assert!(w.positions("s1").is_empty(), "flat, as the venue is");
        assert!(
            w.hand().is_empty(),
            "the hand holds nothing in an owned coin"
        );
        assert!(w.no_algo.is_empty(), "not stated among the no-algo fills");
        assert!(!w.venue_holds(BTreeMap::new(), 600));
        assert!(!w.reconcile(600 + GRACE * 2));
        assert!(w.mismatched.is_empty() && w.adoptions.is_empty());
        assert_eq!(w.resynced("s1"), BTreeMap::from([("BTC".to_string(), 500)]));
        assert_eq!(w.resyncs.len(), 1);
        assert_eq!(
            (w.resyncs[0].coin.as_str(), w.resyncs[0].by),
            ("BTC", BY_FILL)
        );
        assert_eq!(w.take_changed(), BTreeSet::from(["s1".to_string()]));
        assert!(w.take_changed().is_empty(), "asked for once");
    }

    #[test]
    fn a_hand_order_partly_closing_keeps_the_owners_entry() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "2", "100"), &of);
        w.take(fill("2", None, Side::Ask, "1", "110"), &of);
        assert_eq!(s1_holds(&w), (d("1"), d("100")));
    }

    #[test]
    fn a_coin_two_algos_trade_or_none_trades_stays_the_hands() {
        // Owned by none: as before this change.
        let mut w = Window::adopting(GRACE);
        w.set_owners(BTreeMap::from([("ETH".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take(fill("1", None, Side::Bid, "0.1", "3000"), &of)
            .unwrap();
        assert_eq!(strategy, None);
        assert_eq!(w.hand(), holds("0.1"));
        assert!(w.resyncs.is_empty() && w.take_changed().is_empty());
    }

    #[test]
    fn a_dex_coin_is_owned_by_its_ticker() {
        let mut w = Window::adopting(GRACE);
        w.set_owners(BTreeMap::from([("GOLD".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take(unknown("1", "o1", 10, "xyz:GOLD", Side::Bid, "1"), &of)
            .unwrap();
        assert_eq!(strategy.as_deref(), Some("s1"));
        assert_eq!(w.positions("s1")[0].coin, "xyz:GOLD");
    }

    #[test]
    fn an_unknown_orders_fill_in_an_owned_coin_is_the_owners_at_once_and_a_resync_when_a_hands() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        let (strategy, _) = w
            .take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Ask, "2"), &of)
            .unwrap();
        assert_eq!(strategy.as_deref(), Some("s1"), "counted with its owner");
        assert_eq!(s1_holds(&w).0, d("-2"));
        assert!(w.hand().is_empty() && w.no_algo.is_empty());
        assert!(w.is_undetermined("o1"), "the venue is still asked");
        assert!(w.resyncs.is_empty(), "no resync yet");
        assert!(!w.venue_holds(holds("-2"), 1_000));
        // The venue states a hand order: a resync, and no position moves.
        w.settle_hand("o1");
        assert_eq!(s1_holds(&w).0, d("-2"));
        assert_eq!(
            w.resynced("s1"),
            BTreeMap::from([("BTC".to_string(), 1_000)])
        );
        assert!(w.no_algo.is_empty() && w.undetermined().is_empty());
        // Stated once: asking again changes nothing.
        w.settle_hand("o1");
        assert_eq!(w.resyncs.len(), 1);
    }

    #[test]
    fn an_unknown_order_learnt_to_be_the_owners_own_is_no_resync() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Bid, "2"), &of);
        assert!(
            w.settle("o1", &c(7), &of).is_none(),
            "nothing moves: it is where it belongs"
        );
        assert_eq!(s1_holds(&w).0, d("2"));
        assert!(w.resyncs.is_empty() && w.undetermined().is_empty());
    }

    #[test]
    fn an_unknown_order_never_answered_for_is_a_resync_at_ten_minutes() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.take_unanswered(unknown("1", "o1", 1_000, "BTC", Side::Bid, "2"), &of);
        assert!(w.expire(1_000 + ASK_FOR_MS - 1).is_empty());
        assert_eq!(w.expire(1_000 + ASK_FOR_MS), ["o1".to_string()]);
        assert_eq!(w.resyncs.len(), 1);
        assert!(w.no_algo.is_empty());
    }

    #[test]
    fn a_difference_in_an_owned_coin_makes_the_owners_position_the_venues() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "2", "100"), &of);
        w.venue_entries(holds("105"));
        w.venue_holds(holds("1"), 1_000);
        assert!(w.reconcile(1_000 + GRACE - 1), "mismatched meanwhile");
        assert_eq!(
            s1_holds(&w),
            (d("2"), d("100")),
            "inside the grace: unchanged"
        );
        assert!(w.resyncs.is_empty());
        assert!(w.reconcile(1_000 + GRACE), "adopted: matched");
        assert_eq!(
            s1_holds(&w),
            (d("1"), d("105")),
            "the venue's size and entry"
        );
        assert!(
            w.hand().is_empty() && w.adoptions.is_empty(),
            "not the hand's"
        );
        assert!(w.mismatched.is_empty());
        assert_eq!(
            w.resynced("s1"),
            BTreeMap::from([("BTC".to_string(), 1_000 + GRACE)])
        );
        assert_eq!(w.resyncs[0].by, BY_ADOPTION);
        assert_eq!(w.take_changed(), BTreeSet::from(["s1".to_string()]));
        // The fill the history had missed is read: it is already in it.
        assert!(w.take(at("2", 900, None, Side::Ask, "1"), &of).is_none());
        assert_eq!(s1_holds(&w).0, d("1"));
        assert!(!w.reconcile(1_000 + GRACE * 3));
        // One that happened after the adoption is taken as any other.
        w.take(at("3", 1_000 + GRACE + 1, None, Side::Ask, "1"), &of);
        assert!(w.positions("s1").is_empty());
    }

    #[test]
    fn the_owners_own_missed_fill_after_an_adoption_is_published_and_not_counted_twice() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.venue_holds(holds("2"), 1_000);
        w.reconcile(1_000 + GRACE);
        assert_eq!(s1_holds(&w).0, d("2"));
        let (strategy, _) = w
            .take(at("1", 900, Some(&c(7)), Side::Bid, "2"), &of)
            .expect("its algo is still told of its own fill");
        assert_eq!(strategy.as_deref(), Some("s1"));
        assert_eq!(s1_holds(&w).0, d("2"));
    }

    #[test]
    fn with_a_grace_of_zero_an_owned_coins_difference_is_not_adopted() {
        let mut w = Window::default();
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        w.rebuilt = true;
        w.venue_holds(holds("1"), 1_000);
        assert!(w.reconcile(1_000 + SETTLE_MS), "mismatched");
        assert!(!w.reconcile(1_000 + GRACE * 10));
        assert!(w.positions("s1").is_empty() && w.resyncs.is_empty());
        assert!(w.mismatched.contains("BTC"));
    }

    #[test]
    fn a_coin_that_becomes_owned_gives_its_owner_what_the_hand_held() {
        let mut w = Window::adopting(GRACE);
        w.rebuilt = true;
        let of = strategy_by_number(&numbers());
        // The hand: 1 by a stated fill, 2 more adopted.
        w.take(at("1", 100, None, Side::Bid, "1"), &of);
        w.venue_entries(holds("90"));
        w.venue_holds(holds("3"), 200);
        w.reconcile(200 + GRACE);
        assert_eq!(w.hand(), holds("3"));
        w.set_owners(
            BTreeMap::from([("BTC".to_string(), "s1".to_string())]),
            500_000,
        );
        assert_eq!(s1_holds(&w), (d("3"), d("90")), "at the venue's entry");
        assert!(w.hand().is_empty() && w.no_algo.is_empty());
        assert_eq!(w.resyncs.len(), 1, "one resync");
        assert_eq!(w.resynced("s1")["BTC"], 500_000);
        assert!(!w.reconcile(500_000 + GRACE * 2), "still matched");
        // The same owners again: nothing more.
        w.set_owners(
            BTreeMap::from([("BTC".to_string(), "s1".to_string())]),
            600_000,
        );
        assert_eq!(w.resyncs.len(), 1);
        // The hand's fill, remembered, is learnt to be the owner's own
        // order after all: it is where it belongs already.
        assert!(w.settle("o1", &c(7), &of).is_none());
        assert_eq!(s1_holds(&w).0, d("3"));
    }

    #[test]
    fn the_position_set_names_each_resync_later_than_the_last_and_keeps_naming_it() {
        let mut w = owned_by_s1();
        let of = strategy_by_number(&numbers());
        w.take(at("1", 500, None, Side::Bid, "1"), &of);
        assert_eq!(w.resynced("s1")["BTC"], 500);
        // The owner's own fill adds none.
        w.take(at("2", 600, Some(&c(7)), Side::Bid, "1"), &of);
        assert_eq!(w.resynced("s1")["BTC"], 500);
        // A hand fill whose stated time is no later still reads as newer.
        w.take(at("3", 400, None, Side::Ask, "1"), &of);
        assert_eq!(w.resynced("s1")["BTC"], 501);
        assert!(
            w.resynced("s2").is_empty(),
            "another strategy's set names none"
        );
    }

    #[test]
    fn a_window_not_yet_rebuilt_folds_a_hand_fill_to_its_owner_and_states_no_resync() {
        // The rebuild: the history's hand close is its owner's, and the
        // books that come out are flat with nothing to tell the algo.
        let mut w = Window::adopting(GRACE);
        w.set_owners(BTreeMap::from([("BTC".to_string(), "s1".to_string())]), 0);
        let of = strategy_by_number(&numbers());
        w.take(fill("1", Some(&c(7)), Side::Bid, "2", "100"), &of);
        w.take(fill("2", None, Side::Ask, "2", "110"), &of);
        w.rebuilt = true;
        assert!(w.positions("s1").is_empty() && w.hand().is_empty());
        assert!(w.resyncs.is_empty() && w.resynced("s1").is_empty());
    }

    #[test]
    fn a_shared_account_owns_nothing() {
        let mut w = Window::shared(holds("3"), 1_000);
        w.set_owners(
            BTreeMap::from([("BTC".to_string(), "s1".to_string())]),
            1_000,
        );
        let (strategy, _) = w
            .take(at("1", 2_000, None, Side::Bid, "1"), nobody)
            .unwrap();
        assert_eq!(strategy, None);
        assert!(w.resyncs.is_empty() && w.positions("s1").is_empty());
    }
}
