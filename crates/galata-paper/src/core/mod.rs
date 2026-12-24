//! **The pure core** (`add-paper-trading`, design D3): a fold over market data
//! and paper commands into account envelopes.
//!
//! ```text
//!   fold(Engine, Input) -> Step
//!
//!   Input  = Market(Envelope)          quotes, trades, marks, funding, pricing,
//!                                      instruments, gaps: markets.<venue>.<ticker>.*
//!          | Command(seq, Message)     paper.orders.<alias>, in stream order
//!   Step   = envelopes                 accounts.paper.<alias>.<kind>, in order
//!          + refusals                  commands that changed nothing, and why
//! ```
//!
//! **No clock and no I/O.** The engine's time is the newest receipt time it
//! has been given, market data's or a command's. Funding settles, options
//! expire and valuations are published as that time passes, so the same
//! inputs give the same outputs however fast they are fed.
//!
//! **Determinism is by construction**: every map is ordered, and liquidity is
//! shared between paper orders in the order they were accepted.

pub mod account;
pub mod command;
mod linked;
pub mod market;
mod pairs;
mod protection;

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::{
    Account as Alias, AccountMode, Address, Balance, DexEffect, Effect, Envelope, Event, Fill,
    FundingPayment, Kind, LedgerUpdate, Margin, Num, Order, PnlPoint, Position as PositionRow,
    Side, StateSet, Ticker, Venue,
};

use account::{Account, Applied, Closed, Holding, Key, Open, sign};
use command::{Command, Message, OrderType, Place, SCHEMA, TimeInForce};
use market::{DERIVE, HYPERLIQUID, Market, Product};

/// The venue paper accounts are published under.
pub const PAPER: &str = "paper";

/// The margin model a paper account's figures come from (design D8).
pub const MARGIN_MODEL: &str = "paper-simple-v1";

/// The ledger update that starts an epoch (design D9).
pub const EPOCH_UPDATE: &str = "paper_epoch";

/// The window a paper account's PnL points are published under.
pub const PNL_WINDOW: &str = "paper";

const HOUR: i64 = 3_600_000_000;

pub use galata_wire::costs::{Fees, money};

/// The engine's settings: data, so a test can state its own.
#[derive(Debug, Clone, PartialEq)]
pub struct Config {
    /// How old a quote or mark may be and still be filled from or valued at,
    /// per venue. A venue not named uses `default_stale_micros`.
    pub stale_micros: BTreeMap<String, i64>,
    /// See `stale_micros`.
    pub default_stale_micros: i64,
    /// Each venue's base fee rates. A venue not named is charged nothing, and
    /// its fills say so by a fee of zero.
    pub fees: BTreeMap<String, Fees>,
    /// How far from mid a market order may fill: 5%.
    pub band: Num,
    /// How often a held position's valuation is published, at most.
    pub revalue_micros: i64,
    /// How often a PnL point is published for every account.
    pub pnl_micros: i64,
    /// How long without a public trade before a Hyperliquid limit fills at
    /// the touch instead (design D5): the venue's trades are not captured,
    /// or have stopped reaching the engine.
    pub trades_quiet_micros: i64,
}

impl Config {
    fn stale(&self, venue: &Venue) -> i64 {
        self.stale_micros
            .get(venue.as_str())
            .copied()
            .unwrap_or(self.default_stale_micros)
    }

    fn fee(
        &self,
        venue: &Venue,
        quantity: Num,
        price: Num,
        maker: bool,
        index: Option<Num>,
    ) -> Num {
        self.fees
            .get(venue.as_str())
            .map_or(Num::ZERO, |fees| fees.charge(quantity, price, maker, index))
    }
}

impl Default for Config {
    /// The staleness bounds proposed until measured (design D5), and no fees:
    /// the shell states the schedule (`crate::fees`, task 3.4).
    fn default() -> Config {
        Config {
            stale_micros: BTreeMap::from([(HYPERLIQUID.to_string(), 10_000_000)]),
            default_stale_micros: 30_000_000,
            fees: BTreeMap::new(),
            band: Num::new(5, 2),
            revalue_micros: 1_000_000,
            pnl_micros: 300_000_000,
            trades_quiet_micros: 60_000_000,
        }
    }
}

/// One input to the fold.
#[derive(Debug, Clone, PartialEq)]
pub enum Input {
    /// Market data, as the bus carried it.
    Market(Box<Envelope>),
    /// A paper command, with its position in the paper order stream.
    Command {
        /// The stream sequence.
        seq: u64,
        /// The command.
        message: Box<Message>,
    },
}

/// What one input came to.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Step {
    /// What to publish, in order.
    pub envelopes: Vec<Envelope>,
    /// Commands that changed nothing, and why: for the log.
    pub refusals: Vec<String>,
}

/// The engine: every market it has heard of, and every paper account.
#[derive(Debug, Clone, Default)]
pub struct Engine {
    config: Config,
    linked: Vec<linked::Orders>,
    protection: protection::Book,
    now: i64,
    hour: Option<i64>,
    pnl_slot: Option<i64>,
    accepted: u64,
    markets: BTreeMap<Key, Market>,
    accounts: BTreeMap<Alias, Account>,
    /// **The last set published of each account and kind** (`cap-bus-streams`),
    /// so a set identical to it is not published again. `None` while the skip
    /// is off: an engine restored from a checkpoint written before the skip
    /// existed, which must number its replayed outputs as they were numbered.
    published: Option<BTreeMap<(Alias, Kind), StateSet>>,
}

/// What an engine holds, as it is written to a checkpoint.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Snapshot {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    linked: Vec<linked::Orders>,
    #[serde(default, skip_serializing_if = "protection::Book::empty")]
    protection: protection::Book,
    now: i64,
    hour: Option<i64>,
    pnl_slot: Option<i64>,
    accepted: u64,
    #[serde(with = "pairs")]
    markets: BTreeMap<Key, Market>,
    #[serde(with = "pairs")]
    accounts: BTreeMap<Alias, Account>,
    /// The last set published of each account and kind; absent in a
    /// checkpoint written before the skip, which restores with it off.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    published: Option<Vec<(Alias, StateSet)>>,
}

/// What one step is collecting.
#[derive(Default)]
struct Out {
    envelopes: Vec<Envelope>,
    refusals: Vec<String>,
    touched: BTreeSet<Alias>,
    pnl: BTreeSet<Alias>,
}

impl Engine {
    /// An engine with no markets and no accounts.
    pub fn new(config: Config) -> Engine {
        Engine {
            config,
            published: Some(BTreeMap::new()),
            ..Engine::default()
        }
    }

    /// **Turn the unchanged-set skip on**, at a checkpoint: from here the
    /// engine and any engine restored from the checkpoint written next skip
    /// alike, so a replay numbers outputs as they were numbered.
    pub fn skip_unchanged_sets(&mut self) {
        self.published.get_or_insert_with(BTreeMap::new);
    }

    /// The engine's time: the newest receipt it has been given.
    pub fn now(&self) -> i64 {
        self.now
    }

    /// The paper accounts, by alias.
    pub fn accounts(&self) -> &BTreeMap<Alias, Account> {
        &self.accounts
    }

    /// Everything the engine holds, to be written down and read back
    /// ([`Engine::restore`]): a restart from it gives the same outputs.
    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            linked: self.linked.clone(),
            protection: self.protection.clone(),
            now: self.now,
            hour: self.hour,
            pnl_slot: self.pnl_slot,
            accepted: self.accepted,
            markets: self.markets.clone(),
            accounts: self.accounts.clone(),
            published: self.published.as_ref().map(|sets| {
                sets.iter()
                    .map(|((alias, _), set)| (alias.clone(), set.clone()))
                    .collect()
            }),
        }
    }

    /// An engine holding what a snapshot held, under `config`.
    pub fn restore(config: Config, snapshot: Snapshot) -> Engine {
        Engine {
            config,
            linked: snapshot.linked,
            protection: snapshot.protection,
            now: snapshot.now,
            hour: snapshot.hour,
            pnl_slot: snapshot.pnl_slot,
            accepted: snapshot.accepted,
            markets: snapshot.markets,
            accounts: snapshot.accounts,
            published: snapshot.published.map(|sets| {
                sets.into_iter()
                    .map(|(alias, set)| ((alias, set.kind), set))
                    .collect()
            }),
        }
    }

    /// Fold one input in.
    pub fn fold(&mut self, input: Input) -> Step {
        let mut out = Out::default();
        match input {
            Input::Market(envelope) => self.market(*envelope, &mut out),
            Input::Command { seq, message } => self.command(seq, *message, &mut out),
        }
        self.sync_links(&mut out);
        self.disarm_flat();
        self.publish(&mut out);
        Step {
            envelopes: out.envelopes,
            refusals: out.refusals,
        }
    }

    // ---- time ----------------------------------------------------------

    /// Move time to `at`, settling what fell due on the way: each hour's
    /// funding, each option's expiry, each PnL slot.
    fn advance(&mut self, at: i64, out: &mut Out) {
        if at <= self.now {
            return;
        }
        let hour = at.div_euclid(HOUR);
        if let Some(last) = self.hour {
            for h in (last + 1)..=hour {
                self.settle_funding(h * HOUR, out);
            }
        }
        self.hour = Some(hour);
        self.now = at;
        self.expire_links(out);
        self.expire(out);
        let slot = at.div_euclid(self.config.pnl_micros);
        if self.pnl_slot.is_some_and(|last| slot > last) {
            out.pnl.extend(self.accounts.keys().cloned());
        }
        self.pnl_slot = Some(slot);
    }

    fn settle_funding(&mut self, at: i64, out: &mut Out) {
        for (alias, account) in self.accounts.iter_mut() {
            for (key, position) in account.positions.iter_mut() {
                let Some(market) = self.markets.get(key) else {
                    continue;
                };
                if !matches!(market.product(&key.0, &key.1), Ok(Product::Perp { .. })) {
                    continue;
                }
                let (Some(rate), Some((price, _))) = (market.funding_rate, market.valuation())
                else {
                    continue;
                };
                // A long pays a positive rate: signed as the venue signs it.
                let usdc = money(-(position.size * price * rate));
                account.cash += usdc;
                position.funding_all_time += usdc;
                position.funding_since_open += usdc;
                out.envelopes.push(envelope(
                    alias,
                    at,
                    Event::FundingPayment(FundingPayment {
                        dex: dex_of(market),
                        ticker: key.1.clone(),
                        usdc,
                        size: Some(position.size),
                        rate: Some(rate),
                        samples: None,
                    }),
                ));
                out.touched.insert(alias.clone());
            }
        }
    }

    /// Expire the open orders, and settle the positions, of every option past
    /// its expiry.
    fn expire(&mut self, out: &mut Out) {
        let now = self.now;
        let aliases: Vec<Alias> = self.accounts.keys().cloned().collect();
        for alias in aliases {
            let expired_orders: Vec<String> = self.accounts[&alias]
                .open
                .values()
                .filter(|open| {
                    self.expiry(&(open.place.venue.clone(), open.place.ticker.clone()))
                        .is_some_and(|e| e <= now)
                })
                .map(|open| open.place.order_id.clone())
                .collect();
            for order_id in expired_orders {
                self.close(&alias, &order_id, "expired", Some("expired".into()), out);
            }
            let due: Vec<Key> = self.accounts[&alias]
                .positions
                .keys()
                .filter(|key| self.expiry(key).is_some_and(|e| e <= now))
                .cloned()
                .collect();
            for key in due {
                self.settle_option(&alias, &key, out);
            }
        }
    }

    fn expiry(&self, key: &Key) -> Option<i64> {
        match self.markets.get(key)?.product(&key.0, &key.1) {
            Ok(Product::Option { expiry_micros, .. }) => Some(expiry_micros),
            _ => None,
        }
    }

    fn settle_option(&mut self, alias: &Alias, key: &Key, out: &mut Out) {
        let Some(market) = self.markets.get(key) else {
            return;
        };
        let Ok(Product::Option {
            strike,
            expiry_micros,
            call,
            base,
        }) = market.product(&key.0, &key.1)
        else {
            return;
        };
        let stale = self.config.stale(&key.0);
        let own = market.index.filter(|(_, at)| *at >= expiry_micros - stale);
        let underlying = self
            .underlying(&base)
            .and_then(|m| m.index.or(m.mark))
            .filter(|(_, at)| *at >= expiry_micros - stale);
        let Some((index, _)) = own.or(underlying) else {
            if let Some(position) = self
                .accounts
                .get_mut(alias)
                .and_then(|a| a.positions.get_mut(key))
                && !position.awaiting_settlement
            {
                position.awaiting_settlement = true;
                out.touched.insert(alias.clone());
            }
            return;
        };
        let intrinsic = if call {
            (index - strike).max(Num::ZERO)
        } else {
            (strike - index).max(Num::ZERO)
        };
        let dex = dex_of(market);
        let account = self.accounts.get_mut(alias).expect("the alias is held");
        let Some(mut position) = account.positions.remove(key) else {
            return;
        };
        let size = position.size;
        let applied = position.apply(-size, intrinsic);
        // The premium's cash flow: closing a long receives, a short pays.
        account.cash += size * intrinsic;
        let side = if size.is_sign_positive() {
            Side::Ask
        } else {
            Side::Bid
        };
        out.envelopes.push(envelope(
            alias,
            self.now,
            Event::Fill(Fill {
                instrument_venue: Some(key.0.as_str().to_string()),
                dex,
                market: key.1.as_str().to_string(),
                side,
                price: intrinsic,
                size: size.abs(),
                start_position: Some(applied.before),
                direction: Some("Settlement".into()),
                closed_pnl: Some(applied.realised),
                fee: Some(Num::ZERO),
                fee_token: Some("USDC".into()),
                builder_fee: None,
                crossed: None,
                order_id: format!("settlement-{}", key.1),
                trade_id: format!("settlement-{}-{expiry_micros}", key.1),
                twap_id: None,
                liquidated: None,
                fill_model: Some("settlement".into()),
                package: None,
                is_transfer: None,
            }),
        ));
        out.touched.insert(alias.clone());
        out.pnl.insert(alias.clone());
    }

    /// Derive's index for an underlying: `BTC-USD`.
    fn underlying(&self, base: &str) -> Option<&Market> {
        let venue = Venue::new(DERIVE).ok()?;
        let ticker = Ticker::new(format!("{base}-USD")).ok()?;
        self.markets.get(&(venue, ticker))
    }

    /// An option's underlying index, for its fee: its own mark's, or the
    /// underlying's. `None` for anything but an option.
    fn option_index(&self, key: &Key, product: &Product) -> Option<Num> {
        let Product::Option { base, .. } = product else {
            return None;
        };
        self.markets
            .get(key)
            .and_then(|m| m.index)
            .or_else(|| self.underlying(base).and_then(|m| m.index.or(m.mark)))
            .map(|(index, _)| index)
    }

    // ---- market data ---------------------------------------------------

    fn market(&mut self, envelope: Envelope, out: &mut Out) {
        let Address::Venue { venue, ticker } = &envelope.address else {
            return;
        };
        let key: Key = (venue.clone(), ticker.clone());
        self.advance(envelope.recv_micros, out);
        let moved = self
            .markets
            .entry(key.clone())
            .or_default()
            .take(&envelope.event, envelope.recv_micros);
        if moved {
            for account in self.accounts.values_mut() {
                let holds = account.positions.contains_key(&key)
                    || (venue.as_str() == market::RH_CRYPTO
                        && account.holdings.contains_key(ticker.as_str()));
                account.revalue |= holds;
            }
        }
        match &envelope.event {
            Event::Trade(trade) if venue.as_str() == HYPERLIQUID => {
                self.trade_through(&key, trade.price.normalize(), trade.size.normalize(), out);
            }
            // Hyperliquid's limits fill through a public trade while trades
            // arrive, and at the touch when none has for a while: a capture
            // that does not take the venue's trades would leave them resting
            // for ever (design D5).
            Event::Quote(_) if venue.as_str() != HYPERLIQUID || self.trades_quiet(&key) => {
                self.touch(&key, out)
            }
            _ => {}
        }
        self.fire_exits(&key, &envelope, out);
    }

    /// Whether no public trade on this instrument has reached the engine
    /// within [`Config::trades_quiet_micros`].
    fn trades_quiet(&self, key: &Key) -> bool {
        self.markets
            .get(key)
            .and_then(|m| m.last_trade)
            .is_none_or(|at| self.now - at > self.config.trades_quiet_micros)
    }

    /// The resting orders on one instrument, in the order they were accepted.
    fn resting(&self, key: &Key) -> Vec<(u64, Alias, String)> {
        let mut resting: Vec<(u64, Alias, String)> = self
            .accounts
            .iter()
            .flat_map(|(alias, account)| {
                account
                    .open
                    .values()
                    .filter(|open| open.place.venue == key.0 && open.place.ticker == key.1)
                    .map(|open| (open.accepted, alias.clone(), open.place.order_id.clone()))
            })
            .collect();
        resting.sort();
        resting
    }

    /// Hyperliquid: a public trade strictly through a resting limit fills it
    /// at its own price, up to the trade's size, shared in acceptance order.
    fn trade_through(&mut self, key: &Key, price: Num, size: Num, out: &mut Out) {
        if self
            .markets
            .get(key)
            .is_none_or(|m| m.unfillable_until.is_some())
        {
            return;
        }
        let mut available = size;
        for (_, alias, order_id) in self.resting(key) {
            if available <= Num::ZERO {
                break;
            }
            let Some(open) = self.accounts[&alias].open.get(&order_id) else {
                continue;
            };
            let Some(limit) = open.place.limit_price else {
                continue;
            };
            let through = match open.place.side {
                Side::Bid => price < limit,
                Side::Ask => price > limit,
            };
            if !through {
                continue;
            }
            let quantity = self.fillable(&alias, &order_id).min(available);
            if quantity > Num::ZERO {
                available -= quantity;
                self.execute(
                    &alias,
                    &order_id,
                    quantity,
                    limit,
                    true,
                    "trade_through",
                    out,
                );
            }
        }
    }

    /// Derive and Robinhood Crypto: the opposite touch reaching a resting
    /// limit fills it at its own price, up to the quoted size.
    fn touch(&mut self, key: &Key, out: &mut Out) {
        let stale = self.config.stale(&key.0);
        for (_, alias, order_id) in self.resting(key) {
            let Some(open) = self.accounts[&alias].open.get(&order_id) else {
                continue;
            };
            let Some(limit) = open.place.limit_price else {
                continue;
            };
            let side = open.place.side;
            let Some((price, available)) = self.opposite(key, side, stale) else {
                return;
            };
            let crosses = match side {
                Side::Bid => price <= limit,
                Side::Ask => price >= limit,
            };
            if !crosses || available <= Num::ZERO {
                continue;
            }
            let quantity = self.fillable(&alias, &order_id).min(available);
            if quantity > Num::ZERO {
                self.consume(key, side, quantity);
                self.execute(&alias, &order_id, quantity, limit, true, "touch", out);
            }
        }
    }

    /// The opposite side of the newest fresh quote for an order on `side`:
    /// its price and what is left of its size.
    fn opposite(&self, key: &Key, side: Side, stale: i64) -> Option<(Num, Num)> {
        let market = self.markets.get(key)?;
        let quote = market.fresh_quote(self.now, stale)?;
        let (price, size, used) = match side {
            Side::Bid => (quote.ask_px?, quote.ask_sz, market.ask_used),
            Side::Ask => (quote.bid_px?, quote.bid_sz, market.bid_used),
        };
        // A venue that states no size: the whole order may fill.
        let available = size.map_or(Num::MAX, |s| s - used);
        Some((price, available))
    }

    fn consume(&mut self, key: &Key, side: Side, quantity: Num) {
        if let Some(market) = self.markets.get_mut(key) {
            match side {
                Side::Bid => market.ask_used += quantity,
                Side::Ask => market.bid_used += quantity,
            }
        }
    }

    /// What an order may still fill: its remainder, and for a reduce-only
    /// order no more than the account's net position against it.
    fn fillable(&self, alias: &Alias, order_id: &str) -> Num {
        let account = &self.accounts[alias];
        let Some(open) = account.open.get(order_id) else {
            return Num::ZERO;
        };
        let remaining = open.remaining();
        if !open.place.reduce_only {
            return remaining;
        }
        let net = self.net(account, &open.place.venue, &open.place.ticker);
        if net.is_zero() || net.is_sign_positive() == (open.sign() > Num::ZERO) {
            return Num::ZERO;
        }
        remaining.min(net.abs())
    }

    fn net(&self, account: &Account, venue: &Venue, ticker: &Ticker) -> Num {
        if venue.as_str() == market::RH_CRYPTO {
            return account
                .holdings
                .get(ticker.as_str())
                .map_or(Num::ZERO, |h| h.quantity);
        }
        account
            .positions
            .get(&(venue.clone(), ticker.clone()))
            .map_or(Num::ZERO, |p| p.size)
    }

    // ---- commands ------------------------------------------------------

    fn command(&mut self, seq: u64, message: Message, out: &mut Out) {
        self.advance(message.received_micros, out);
        if message.schema != SCHEMA {
            out.refusals.push(format!(
                "#{seq}: schema {} is not {SCHEMA}; not read",
                message.schema
            ));
            return;
        }
        let alias = message.alias;
        if self.link_command(&alias, &message.command, out) {
            return;
        }
        match &message.command {
            Command::Reset { .. } | Command::CancelAll => {
                self.protection.exits.retain(|x| x.alias != alias)
            }
            Command::Cancel { order_id } if self.withdraw_watch(&alias, order_id) => return,
            Command::Place(p) if self.reserved(&alias, &p.order_id) => {
                out.refusals
                    .push(format!("#{seq}: reserved conditional id"));
                return;
            }
            _ => {}
        }
        match message.command {
            Command::Create { cash } => {
                if self.accounts.contains_key(&alias) {
                    out.refusals
                        .push(format!("#{seq}: {alias} exists; not created again"));
                    return;
                }
                self.accounts.insert(alias.clone(), Account::default());
                self.start_epoch(&alias, cash, out);
            }
            Command::Reset { cash } => {
                if !self.accounts.contains_key(&alias) {
                    out.refusals
                        .push(format!("#{seq}: no account {alias} to reset"));
                    return;
                }
                let open: Vec<String> = self.accounts[&alias].open.keys().cloned().collect();
                for order_id in open {
                    self.close(&alias, &order_id, "cancelled", Some("reset".into()), out);
                }
                let account = self.accounts.get_mut(&alias).expect("held");
                account.positions.clear();
                account.holdings.clear();
                account.below_maintenance = false;
                self.start_epoch(&alias, cash, out);
            }
            Command::Place(place) => self.place(seq, &alias, place, out),
            Command::Amend {
                order_id,
                price,
                size,
            } => self.amend(seq, &alias, &order_id, price, size, out),
            Command::Cancel { order_id } => {
                if let Some(why) = self.not_open(&alias, &order_id) {
                    out.refusals.push(format!("#{seq}: {why}"));
                    return;
                }
                self.close(&alias, &order_id, "cancelled", Some("client".into()), out);
            }
            Command::CancelAll => {
                let Some(account) = self.accounts.get(&alias) else {
                    out.refusals.push(format!("#{seq}: no account {alias}"));
                    return;
                };
                let open: Vec<String> = account.open.keys().cloned().collect();
                for order_id in open {
                    self.close(&alias, &order_id, "cancelled", Some("client".into()), out);
                }
            }
        }
    }

    fn start_epoch(&mut self, alias: &Alias, cash: Num, out: &mut Out) {
        let account = self.accounts.get_mut(alias).expect("held");
        account.epoch += 1;
        account.cash = cash;
        account.start_cash = cash;
        out.envelopes.push(envelope(
            alias,
            self.now,
            Event::LedgerUpdate(LedgerUpdate {
                kind: EPOCH_UPDATE.into(),
                effect: Effect::Known(vec![DexEffect {
                    dex: None,
                    usdc: cash,
                }]),
                counterparty: None,
                token: None,
                amount: Some(cash),
                fee: None,
                // An epoch's starting cash is the engine's own entry, not a
                // movement a venue stated: no direction.
                direction: None,
                fee_token: None,
            }),
        ));
        out.touched.insert(alias.clone());
        out.pnl.insert(alias.clone());
    }

    fn not_open(&self, alias: &Alias, order_id: &str) -> Option<String> {
        let Some(account) = self.accounts.get(alias) else {
            return Some(format!("no account {alias}"));
        };
        if account.open.contains_key(order_id) {
            return None;
        }
        Some(match account.closed.get(order_id) {
            Some(closed) => format!("order {order_id} is {}", closed.status),
            None => format!("no order {order_id} on {alias}"),
        })
    }

    fn place(&mut self, seq: u64, alias: &Alias, place: Place, out: &mut Out) {
        let Some(account) = self.accounts.get(alias) else {
            out.refusals.push(format!("#{seq}: no account {alias}"));
            return;
        };
        if account.open.contains_key(&place.order_id)
            || account.closed.contains_key(&place.order_id)
        {
            out.refusals
                .push(format!("#{seq}: order {} already placed", place.order_id));
            return;
        }
        let mut place = place;
        place.size = place.size.normalize();
        place.limit_price = place.limit_price.map(|p| p.normalize());
        let key: Key = (place.venue.clone(), place.ticker.clone());
        let order_id = place.order_id.clone();
        self.accepted += 1;
        let open = Open {
            place,
            accepted: self.accepted,
            filled: Num::ZERO,
            filled_notional: Num::ZERO,
            fills: 0,
            placed_micros: self.now,
        };
        if let Err(reason) = self.admissible(alias, &key, &open) {
            self.reject(alias, open, reason, out);
            return;
        }
        let account = self.accounts.get_mut(alias).expect("held");
        account.open.insert(order_id.clone(), open);
        self.update(alias, &order_id, "open", None, out);
        self.take(alias, &order_id, out);
    }

    /// Fill what an order can take at once, and settle its remainder: a market
    /// or immediate-or-cancel order's is cancelled, a resting limit's rests.
    fn take(&mut self, alias: &Alias, order_id: &str, out: &mut Out) {
        let Some(open) = self.accounts[alias].open.get(order_id).cloned() else {
            return;
        };
        let key: Key = (open.place.venue.clone(), open.place.ticker.clone());
        let stale = self.config.stale(&key.0);
        let side = open.place.side;
        let market_order = open.place.order_type == OrderType::Market;
        let mut why_not: Option<&str> = None;
        match (
            self.opposite(&key, side, stale),
            self.markets.get(&key).and_then(Market::mid),
        ) {
            (Some((price, available)), Some(mid)) => {
                let band = match side {
                    Side::Bid => mid * (Num::ONE + self.config.band),
                    Side::Ask => mid * (Num::ONE - self.config.band),
                };
                let bound = if market_order {
                    band
                } else {
                    open.place.limit_price.unwrap_or(band)
                };
                let within = match side {
                    Side::Bid => price <= bound,
                    Side::Ask => price >= bound,
                };
                if within && available > Num::ZERO {
                    let quantity = self.fillable(alias, order_id).min(available);
                    if quantity > Num::ZERO {
                        self.consume(&key, side, quantity);
                        self.execute(alias, order_id, quantity, price, false, "touch", out);
                    } else if open.place.reduce_only {
                        why_not = Some("reduce_only");
                    }
                } else if market_order {
                    why_not = Some("no_liquidity_within_band");
                }
            }
            _ if market_order => why_not = Some("no_market_data"),
            _ => {}
        }
        if !self.accounts[alias].open.contains_key(order_id) {
            return;
        }
        if market_order || open.place.time_in_force == TimeInForce::Ioc {
            let reason = why_not.unwrap_or(if market_order {
                "no_liquidity_within_band"
            } else {
                "immediate_or_cancel"
            });
            self.close(alias, order_id, "cancelled", Some(reason.into()), out);
        }
    }

    fn amend(
        &mut self,
        seq: u64,
        alias: &Alias,
        order_id: &str,
        price: Option<Num>,
        size: Option<Num>,
        out: &mut Out,
    ) {
        if let Some(why) = self.not_open(alias, order_id) {
            out.refusals.push(format!("#{seq}: {why}"));
            return;
        }
        let mut amended = self.accounts[alias].open[order_id].clone();
        if amended.place.order_type != OrderType::Limit {
            out.refusals
                .push(format!("#{seq}: order {order_id} is not a limit"));
            return;
        }
        if let Some(price) = price {
            amended.place.limit_price = Some(price);
        }
        if let Some(size) = size {
            if size <= amended.filled {
                out.refusals.push(format!(
                    "#{seq}: order {order_id} has filled {}, not more than {size}",
                    amended.filled
                ));
                return;
            }
            amended.place.size = size;
        }
        let key: Key = (amended.place.venue.clone(), amended.place.ticker.clone());
        let previous = self
            .accounts
            .get_mut(alias)
            .and_then(|a| a.open.remove(order_id))
            .expect("open");
        if let Err(reason) = self.admissible(alias, &key, &amended) {
            self.accounts
                .get_mut(alias)
                .expect("held")
                .open
                .insert(order_id.to_string(), previous);
            out.refusals
                .push(format!("#{seq}: amendment of {order_id} refused: {reason}"));
            return;
        }
        self.accounts
            .get_mut(alias)
            .expect("held")
            .open
            .insert(order_id.to_string(), amended);
        self.update(alias, order_id, "open", Some("amended".into()), out);
        self.take(alias, order_id, out);
    }

    /// Whether an order may be accepted: its instrument, its reduce-only rule,
    /// and the account's cash and margin (design D8).
    fn admissible(&self, alias: &Alias, key: &Key, open: &Open) -> Result<(), String> {
        let market = self.markets.get(key).cloned().unwrap_or_default();
        let product = market.product(&key.0, &key.1).map_err(|e| e.reason())?;
        if let Product::Option { expiry_micros, .. } = product
            && expiry_micros <= self.now
        {
            return Err("expired".into());
        }
        let account = &self.accounts[alias];
        let net = self.net(account, &key.0, &key.1);
        let side = sign(open.place.side);
        if open.place.reduce_only && (net.is_zero() || net.is_sign_positive() == (side > Num::ZERO))
        {
            return Err("reduce_only".into());
        }
        let price = match open.place.order_type {
            OrderType::Limit => open
                .place
                .limit_price
                .ok_or("a limit order needs a price")?,
            // With no fresh quote it is accepted and then cancelled as
            // `no_market_data` (`paper-execution`), checked here at the
            // newest valuation.
            OrderType::Market => self
                .opposite(key, open.place.side, self.config.stale(&key.0))
                .map(|(price, _)| price)
                .or(market.valuation().map(|(price, _)| price))
                .unwrap_or(Num::ZERO),
        };
        let size = open.remaining();
        let fee = self
            .config
            .fee(&key.0, size, price, false, self.option_index(key, &product));
        match &product {
            Product::Spot { asset } => {
                if side > Num::ZERO {
                    let free = account.cash - self.cash_committed(account);
                    if size * price + fee > free {
                        return Err(format!("insufficient_cash: {free} USDC free"));
                    }
                } else {
                    let held = account
                        .holdings
                        .get(asset)
                        .map_or(Num::ZERO, |h| h.quantity);
                    let committed = self.sells_committed(account, key);
                    if size > held - committed {
                        return Err(format!("insufficient_balance: {held} {asset} held"));
                    }
                }
                Ok(())
            }
            Product::Option { .. } | Product::Perp { .. } => {
                if matches!(product, Product::Option { .. }) && side > Num::ZERO {
                    // The part that opens or adds to a long is paid in cash.
                    let closing = if net < Num::ZERO {
                        net.abs().min(size)
                    } else {
                        Num::ZERO
                    };
                    let premium = (size - closing) * price + fee;
                    let free = account.cash - self.cash_committed(account);
                    if premium > free {
                        return Err(format!("insufficient_cash: {free} USDC free"));
                    }
                }
                // The order counts as one more resting order on its side: a
                // bid beside a resting ask adds no margin the ask had not.
                let positions = self.initial_margin(account, None);
                let before = positions + self.commitments(account, None);
                let after = positions + self.commitments(account, Some((key, open, price)));
                let equity = self.equity(account);
                if after > equity && after > before {
                    return Err(format!(
                        "insufficient_margin: {after} of initial margin exceeds {equity} of equity"
                    ));
                }
                Ok(())
            }
        }
    }

    fn reject(&mut self, alias: &Alias, open: Open, reason: String, out: &mut Out) {
        let order_id = open.place.order_id.clone();
        let row = self.order_row(&open, "rejected", Some(reason));
        let account = self.accounts.get_mut(alias).expect("held");
        account.closed.insert(
            order_id,
            Closed {
                status: "rejected".into(),
            },
        );
        out.envelopes
            .push(envelope(alias, self.now, Event::OrderUpdate(row)));
        out.touched.insert(alias.clone());
    }

    fn close(
        &mut self,
        alias: &Alias,
        order_id: &str,
        status: &'static str,
        reason: Option<String>,
        out: &mut Out,
    ) {
        let account = self.accounts.get_mut(alias).expect("held");
        let Some(open) = account.open.remove(order_id) else {
            return;
        };
        account.closed.insert(
            order_id.to_string(),
            Closed {
                status: status.into(),
            },
        );
        let row = self.order_row(&open, status, reason);
        out.envelopes
            .push(envelope(alias, self.now, Event::OrderUpdate(row)));
        out.touched.insert(alias.clone());
    }

    fn update(
        &mut self,
        alias: &Alias,
        order_id: &str,
        status: &'static str,
        reason: Option<String>,
        out: &mut Out,
    ) {
        let open = self.accounts[alias].open[order_id].clone();
        let row = self.order_row(&open, status, reason);
        out.envelopes
            .push(envelope(alias, self.now, Event::OrderUpdate(row)));
        out.touched.insert(alias.clone());
    }

    // ---- fills ---------------------------------------------------------

    /// Fill `quantity` of an order at `price`.
    #[allow(clippy::too_many_arguments)]
    fn execute(
        &mut self,
        alias: &Alias,
        order_id: &str,
        quantity: Num,
        price: Num,
        maker: bool,
        model: &str,
        out: &mut Out,
    ) {
        let open = self.accounts[alias].open[order_id].clone();
        let key: Key = (open.place.venue.clone(), open.place.ticker.clone());
        let market = self.markets.get(&key).cloned().unwrap_or_default();
        let Ok(product) = market.product(&key.0, &key.1) else {
            return;
        };
        let fee = self.config.fee(
            &key.0,
            quantity,
            price,
            maker,
            self.option_index(&key, &product),
        );
        let signed = quantity * open.sign();
        let account = self.accounts.get_mut(alias).expect("held");
        let (applied, direction) = match &product {
            Product::Perp { .. } | Product::Option { .. } => {
                let position = account.positions.entry(key.clone()).or_default();
                let applied = position.apply(signed, price);
                if position.size.is_zero() {
                    account.positions.remove(&key);
                }
                if matches!(product, Product::Option { .. }) {
                    account.cash -= signed * price;
                } else {
                    account.cash += applied.realised;
                }
                (applied, direction_of(applied.before, signed))
            }
            Product::Spot { asset } => {
                let holding = account.holdings.entry(asset.clone()).or_default();
                let before = holding.quantity;
                let mut realised = Num::ZERO;
                if signed > Num::ZERO {
                    holding.quantity += quantity;
                    holding.cost += quantity * price;
                } else {
                    let average = if before.is_zero() {
                        Num::ZERO
                    } else {
                        money(holding.cost / before)
                    };
                    realised = (price - average) * quantity;
                    holding.cost -= average * quantity;
                    holding.quantity -= quantity;
                }
                if holding.quantity.is_zero() {
                    account.holdings.remove(asset);
                }
                account.cash -= signed * price;
                let direction = if signed > Num::ZERO { "Buy" } else { "Sell" };
                (Applied { before, realised }, direction.to_string())
            }
        };
        account.cash -= fee;
        let open = account.open.get_mut(order_id).expect("open");
        open.filled += quantity;
        open.filled_notional += quantity * price;
        open.fills += 1;
        let trade_id = format!("{order_id}-{}", open.fills);
        let done = open.remaining() <= Num::ZERO;
        out.envelopes.push(envelope(
            alias,
            self.now,
            Event::Fill(Fill {
                instrument_venue: Some(key.0.as_str().to_string()),
                dex: dex_of(&market),
                market: key.1.as_str().to_string(),
                side: open.place.side,
                price,
                size: quantity,
                start_position: Some(applied.before),
                direction: Some(direction),
                closed_pnl: Some(applied.realised),
                fee: Some(fee),
                fee_token: Some("USDC".into()),
                builder_fee: None,
                crossed: Some(!maker),
                order_id: order_id.to_string(),
                trade_id,
                twap_id: None,
                liquidated: None,
                fill_model: Some(model.to_string()),
                package: None,
                is_transfer: None,
            }),
        ));
        out.touched.insert(alias.clone());
        out.pnl.insert(alias.clone());
        if done {
            self.close(alias, order_id, "filled", None, out);
        }
    }

    // ---- valuation and margin -------------------------------------------

    /// Cash, plus each holding at its valuation (design D8).
    fn equity(&self, account: &Account) -> Num {
        let mut equity = account.cash;
        for (key, position) in &account.positions {
            let market = self.markets.get(key);
            let price = market
                .and_then(Market::valuation)
                .map_or(position.entry, |(p, _)| p);
            match market.map(|m| m.product(&key.0, &key.1)) {
                Some(Ok(Product::Option { .. })) => equity += position.size * price,
                _ => equity += position.size * (price - position.entry),
            }
        }
        for (asset, holding) in &account.holdings {
            let price = self
                .spot_market(asset)
                .and_then(Market::valuation)
                .map_or(Num::ZERO, |(p, _)| p);
            equity += holding.quantity * price;
        }
        equity
    }

    fn spot_market(&self, asset: &str) -> Option<&Market> {
        let key = (
            Venue::new(market::RH_CRYPTO).ok()?,
            Ticker::new(asset).ok()?,
        );
        self.markets.get(&key)
    }

    /// The initial margin of every position, with one instrument's position
    /// replaced by `(key, size, price)` to ask what an order would make it.
    fn initial_margin(&self, account: &Account, instead: Option<(&Key, Num, Num)>) -> Num {
        let mut keys: BTreeSet<&Key> = account.positions.keys().collect();
        if let Some((key, _, _)) = instead {
            keys.insert(key);
        }
        keys.into_iter()
            .map(|key| {
                let (size, fallback) = match instead {
                    Some((k, size, price)) if k == key => (size, price),
                    _ => {
                        let p = &account.positions[key];
                        (p.size, p.entry)
                    }
                };
                self.position_margin(key, size, fallback)
            })
            .sum()
    }

    /// One position's initial margin: a perpetual's notional over its maximum
    /// leverage; a short option's greater of 10% of its index and its mark,
    /// per contract; a long option's nothing.
    fn position_margin(&self, key: &Key, size: Num, fallback: Num) -> Num {
        let Some(market) = self.markets.get(key) else {
            return Num::ZERO;
        };
        let price = market.valuation().map_or(fallback, |(p, _)| p);
        match market.product(&key.0, &key.1) {
            Ok(Product::Perp { max_leverage }) => money(size.abs() * price / max_leverage),
            Ok(Product::Option { base, .. }) if size < Num::ZERO => {
                let index = market
                    .index
                    .or_else(|| self.underlying(&base).and_then(|m| m.index.or(m.mark)))
                    .map_or(Num::ZERO, |(i, _)| i);
                size.abs() * (index * Num::new(10, 2)).max(price)
            }
            _ => Num::ZERO,
        }
    }

    /// What resting orders that open or add would take in margin when filled.
    ///
    /// Per instrument, the bids and the asks are each taken as filling
    /// together, and only the side that would take more is counted: once one
    /// side fills, the other reduces what it made, so both cannot add at once.
    /// The venues hold margin for one side, so a grid that rests a bid and an
    /// ask in each instrument fits the same account here as there.
    ///
    /// `candidate` is an order being admitted, with its price, counted as if
    /// it rested too.
    fn commitments(&self, account: &Account, candidate: Option<(&Key, &Open, Num)>) -> Num {
        // Per instrument: the bid size and the ask size, each with the highest
        // price on its side, used only when the instrument has no mark.
        let mut sides: BTreeMap<Key, [(Num, Num); 2]> = BTreeMap::new();
        let resting = account.open.values().map(|open| {
            let key: Key = (open.place.venue.clone(), open.place.ticker.clone());
            (key, open, open.place.limit_price.unwrap_or(Num::ZERO))
        });
        let candidate = candidate.map(|(key, open, price)| (key.clone(), open, price));
        for (key, open, price) in resting.chain(candidate) {
            if open.place.reduce_only {
                continue;
            }
            let side = usize::from(open.place.side == Side::Ask);
            let entry = &mut sides.entry(key).or_default()[side];
            entry.0 += open.remaining();
            entry.1 = entry.1.max(price);
        }
        sides
            .into_iter()
            .map(|(key, [(bids, bid_price), (asks, ask_price)])| {
                let net = self.net(account, &key.0, &key.1);
                let adds = |size: Num, price: Num| {
                    (self.position_margin(&key, net + size, price)
                        - self.position_margin(&key, net, price))
                    .max(Num::ZERO)
                };
                adds(bids, bid_price).max(adds(-asks, ask_price))
            })
            .sum()
    }

    /// Cash resting buys of spot and options would spend.
    fn cash_committed(&self, account: &Account) -> Num {
        account
            .open
            .values()
            .filter(|open| open.place.side == Side::Bid && !open.place.reduce_only)
            .filter(|open| {
                let key: Key = (open.place.venue.clone(), open.place.ticker.clone());
                matches!(
                    self.markets.get(&key).map(|m| m.product(&key.0, &key.1)),
                    Some(Ok(Product::Spot { .. } | Product::Option { .. }))
                )
            })
            .map(|open| open.remaining() * open.place.limit_price.unwrap_or(Num::ZERO))
            .sum()
    }

    fn sells_committed(&self, account: &Account, key: &Key) -> Num {
        account
            .open
            .values()
            .filter(|o| {
                o.place.side == Side::Ask && o.place.venue == key.0 && o.place.ticker == key.1
            })
            .map(Open::remaining)
            .sum()
    }

    // ---- publication ---------------------------------------------------

    /// Publish the state of every account this step touched, and of those
    /// whose holdings were revalued at least a second ago; and the PnL points
    /// due.
    fn publish(&mut self, out: &mut Out) {
        let now = self.now;
        let due: Vec<Alias> = self
            .accounts
            .iter()
            .filter(|(alias, account)| {
                out.touched.contains(*alias)
                    || (account.revalue
                        && now - account.published_micros >= self.config.revalue_micros)
            })
            .map(|(alias, _)| alias.clone())
            .collect();
        for alias in &due {
            let sets = self.state(alias);
            for set in sets {
                if let Some(published) = &mut self.published {
                    let key = (alias.clone(), set.kind);
                    if published.get(&key) == Some(&set) {
                        continue;
                    }
                    published.insert(key, set.clone());
                }
                out.envelopes
                    .push(envelope(alias, now, Event::StateSet(set)));
            }
            let account = self.accounts.get_mut(alias).expect("held");
            account.published_micros = now;
            account.revalue = false;
        }
        let pnl: Vec<Alias> = out.pnl.iter().cloned().collect();
        for alias in pnl {
            let Some(account) = self.accounts.get(&alias) else {
                continue;
            };
            let equity = self.equity(account);
            let initial = self.initial_margin(account, None);
            out.envelopes.push(envelope(
                &alias,
                now,
                Event::PnlPoint(PnlPoint {
                    window: PNL_WINDOW.into(),
                    account_value: Some(equity),
                    pnl: Some(equity - account.start_cash),
                    initial_margin: Some(initial),
                    maintenance_margin: Some(initial / Num::TWO),
                }),
            ));
        }
    }

    /// An account's state: its open orders, positions, balances and margin,
    /// each one complete set.
    fn state(&mut self, alias: &Alias) -> Vec<StateSet> {
        let account = &self.accounts[alias];
        let now = self.now;
        let mut opens: Vec<&Open> = account.open.values().collect();
        opens.sort_by_key(|open| open.accepted);
        let orders: Vec<Event> = opens
            .into_iter()
            .map(|open| Event::Order(self.order_row(open, "open", None)))
            .collect();

        let positions: Vec<Event> = account
            .positions
            .iter()
            .map(|(key, position)| {
                let market = self.markets.get(key);
                let stale = self.config.stale(&key.0);
                let fresh = market.and_then(|m| m.fresh_valuation(now, stale));
                let max_leverage = market
                    .and_then(|m| m.instrument.as_ref())
                    .and_then(|i| i.max_leverage);
                Event::Position(PositionRow {
                    instrument_venue: Some(key.0.as_str().to_string()),
                    dex: market.and_then(dex_of),
                    ticker: key.1.clone(),
                    size: position.size,
                    entry_price: Some(position.entry),
                    // Stale is stated by absence: no mark, no unrealised.
                    mark: fresh,
                    position_value: fresh.map(|p| (position.size * p).abs()),
                    unrealised_pnl: fresh.map(|p| position.size * (p - position.entry)),
                    return_on_equity: None,
                    liquidation_price: None,
                    leverage: None,
                    leverage_type: Some("cross".into()),
                    max_leverage,
                    margin_used: Some(self.position_margin(key, position.size, position.entry)),
                    funding_all_time: Some(-position.funding_all_time),
                    funding_since_open: Some(-position.funding_since_open),
                    funding_since_change: None,
                })
            })
            .collect();

        let mut balances = vec![Event::Balance(Balance {
            asset: "USDC".into(),
            token_index: None,
            total: account.cash,
            hold: Some(self.cash_committed(account)),
            entry_notional: None,
            spot_hold: None,
            ltv: None,
            supplied: None,
        })];
        for (asset, Holding { quantity, cost }) in &account.holdings {
            let hold = Venue::new(market::RH_CRYPTO)
                .ok()
                .zip(Ticker::new(asset.clone()).ok())
                .map_or(Num::ZERO, |key| self.sells_committed(account, &key));
            balances.push(Event::Balance(Balance {
                asset: asset.clone(),
                token_index: None,
                total: *quantity,
                hold: Some(hold),
                entry_notional: Some(*cost),
                spot_hold: None,
                ltv: None,
                supplied: None,
            }));
        }

        let equity = self.equity(account);
        let initial = self.initial_margin(account, None);
        let maintenance = initial / Num::TWO;
        let commitments = self.commitments(account, None);
        let below = equity < maintenance;
        let notional: Num = account
            .positions
            .iter()
            .map(|(key, p)| {
                let price = self
                    .markets
                    .get(key)
                    .and_then(Market::valuation)
                    .map_or(p.entry, |(price, _)| price);
                (p.size * price).abs()
            })
            .sum();
        let margin = vec![Event::Margin(Margin {
            dex: None,
            mode: AccountMode::Default,
            equity_not_held: None,
            account_value: Some(equity),
            total_notional: Some(notional),
            total_raw_usd: Some(account.cash),
            margin_used: Some(initial),
            maintenance_margin_used: Some(maintenance),
            withdrawable: Some((equity - initial - commitments).max(Num::ZERO)),
            below_maintenance: Some(below),
            margin_model: Some(MARGIN_MODEL.into()),
        })];
        self.accounts
            .get_mut(alias)
            .expect("held")
            .below_maintenance = below;

        [
            (Kind::Orders, orders),
            (Kind::Positions, positions),
            (Kind::Balances, balances),
            (Kind::Margin, margin),
        ]
        .into_iter()
        .filter_map(|(kind, rows)| StateSet::of(kind, rows))
        .collect()
    }

    fn order_row(&self, open: &Open, status: &str, reason: Option<String>) -> Order {
        let key: Key = (open.place.venue.clone(), open.place.ticker.clone());
        Order {
            instrument_venue: Some(key.0.as_str().to_string()),
            dex: self.markets.get(&key).and_then(dex_of),
            market: open.place.ticker.as_str().to_string(),
            side: open.place.side,
            order_id: open.place.order_id.clone(),
            client_id: Some(open.place.client_order_id.clone()),
            order_type: open.place.order_type.as_str().into(),
            trigger_type: None,
            is_trigger: Some(false),
            position_tpsl: None,
            size: Some(open.place.size),
            remaining: Some(open.remaining()),
            limit_price: open.place.limit_price,
            trigger_price: None,
            trigger_condition: None,
            reduce_only: Some(open.place.reduce_only),
            time_in_force: Some(open.place.time_in_force.as_str().into()),
            status: Some(status.into()),
            placed_micros: Some(open.placed_micros),
            strategy: Some(open.place.strategy.clone()),
            reason,
        }
    }
}

fn envelope(alias: &Alias, at: i64, event: Event) -> Envelope {
    Envelope::for_account(
        Venue::new(PAPER).expect("a token"),
        alias.clone(),
        Some(at),
        at,
        event,
    )
}

fn dex_of(market: &Market) -> Option<String> {
    market.instrument.as_ref().and_then(|i| i.dex.clone())
}

fn direction_of(before: Num, signed: Num) -> String {
    let after = before + signed;
    let opening = before.is_zero() || before.is_sign_positive() == signed.is_sign_positive();
    match (opening, signed.is_sign_positive()) {
        (true, true) => "Open Long",
        (true, false) => "Open Short",
        (false, true) if after > Num::ZERO => "Short > Long",
        (false, false) if after < Num::ZERO => "Long > Short",
        (false, true) => "Close Short",
        (false, false) => "Close Long",
    }
    .to_string()
}

#[cfg(test)]
mod tests;

impl galata_exec_core::Adapter for Engine {
    type Input = Input;
    type Output = Step;
    async fn dispatch(&mut self, input: Input) -> Step {
        self.fold(input)
    }
}
