//! The fold: an account's positions, basis and realised P&L, **derived from
//! its fills and checked three ways** — never asserted.
//!
//! ```text
//!   ledger::events::History ──▶ fills · funding · updates · snapshots, as they settle
//!        │
//!        ├─ books per (dex, ticker)     weighted average; a flip realises fully
//!        ├─ continuity                  each fill's startPosition vs the book
//!        ├─ realised                    the fold vs the venue's closedPnl
//!        └─ snapshots                   the book vs szi and entryPx at that moment
//! ```
//!
//! **The arithmetic is legacy's** (`crates/fold/src/lib.rs`), carried with its
//! rules: flat has no basis, a fill is applied once, an uninterpretable fill
//! poisons its book and nothing resurrects it, and absence is kept apart from
//! zero. **The anchor is the venue's**: a book opens at its first held fill's
//! `startPosition`, and where that is not zero the basis is *unknown* until the
//! book is next flat, rather than invented.
//!
//! **Kept, not refolded** (`bound-ledger-memory`): a [`Folder`] holds one
//! account's books and running report between passes, and takes rows as they
//! settle, in venue time, each once. A snapshot settles once an events read
//! received the allowance after its venue time has been taken, so the fills
//! before it are in its books; a row that arrives behind that is folded when
//! it comes, and said. Because settling is decided by the record's receipts,
//! a start that reads the record again folds it to the same report.
//!
//! **The checks report, never judge** (legacy `reconcile`): agreement within
//! a declared tolerance is agreement and is counted; a difference carries both
//! figures. Measured 2026-09-25 (`design/measured.md`, *what a fold can check a
//! fill against*): `closedPnl` excludes the fee, contrary to the venue's
//! documentation, and the venue's rounding is relative to notional.

use std::collections::{BTreeMap, BTreeSet};

use galata_wire::{AccountMode, Effect, Envelope, Event, Fill, Num, Side, Ticker};

/// What the realised figure does **not** include, stated by the type.
pub const REALISED_EXCLUDES: &[&str] = &["fees", "funding"];

/// The declared tolerances. **Undeclared is zero** (legacy `reconcile`): a
/// fold without them refuses rather than defaulting.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tolerances {
    /// An absolute size: positions within it agree.
    pub position: Num,
    /// A fraction: realised P&L within it times the fill's closed notional
    /// agrees, and a basis within it times the price.
    pub relative: Num,
}

/// A book's cost basis. **Three states, not an option**: a flat book has no
/// basis because zero is a price; an inherited position has one the fold
/// cannot know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case", tag = "state", content = "price")]
pub enum Basis {
    /// No position.
    Flat,
    /// The weighted-average entry of the open position.
    Known(Num),
    /// A position the fold inherited from before its first held fill, or
    /// re-anchored to after a break. Known again once the book is flat.
    Unknown,
}

/// One book, folded.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Book {
    position: Num,
    basis: Option<Basis>,
    realised: Num,
    realised_not_held: u32,
    fees: Num,
    fees_unrecorded: u32,
    funding: Num,
    seen: BTreeSet<(String, String)>,
    poisoned_by: Option<(String, String)>,
    after_poison: u32,
}

impl Book {
    fn basis(&self) -> Basis {
        self.basis.unwrap_or(Basis::Flat)
    }
}

/// Where a fill's stated start position disagreed with the book.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Break {
    /// The dex. `None` is the main one.
    pub dex: Option<String>,
    /// The instrument.
    pub ticker: String,
    /// The fill whose `startPosition` disagreed: the first after the gap.
    pub trade_id: String,
    /// Its order.
    pub order_id: String,
    /// When.
    pub at_micros: Option<i64>,
    /// The book's position before it.
    pub folded: Num,
    /// What the venue said the position was.
    pub stated: Num,
}

/// Where the fold's realised P&L and the venue's disagreed beyond tolerance.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Skew {
    /// The dex.
    pub dex: Option<String>,
    /// The instrument.
    pub ticker: String,
    /// The fill.
    pub trade_id: String,
    /// Its order.
    pub order_id: String,
    /// Realised by the fold, fees excluded.
    pub folded: Num,
    /// The venue's `closedPnl`.
    pub stated: Num,
    /// `stated − folded`.
    pub difference: Num,
}

/// Where a book and a snapshot disagreed beyond tolerance.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct SnapshotDifference {
    /// The dex.
    pub dex: Option<String>,
    /// The instrument.
    pub ticker: String,
    /// The snapshot's venue time.
    pub at_micros: i64,
    /// `position` or `basis`.
    pub quantity: &'static str,
    /// The fold's figure; absent where the fold holds no such book.
    pub folded: Option<Num>,
    /// The snapshot's; absent where the snapshot holds none.
    pub stated: Option<Num>,
}

/// A liquidation the fold could not apply: the venue stated that a share of
/// the account was taken and not how much of each instrument, so every book
/// the account holds may be wrong from here, and none was changed by an
/// assumed share.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct LiquidationBreak {
    /// The liquidation's identifier, as recorded.
    pub id: String,
    /// When.
    pub at_micros: Option<i64>,
    /// The share of the account the venue says was taken, where it says.
    pub share: Option<Num>,
}

/// An option held to its expiry: its book is closed, by its settlement or by
/// a snapshot after the expiry that no longer holds it.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Expired {
    /// The instrument.
    pub ticker: String,
    /// When it expired.
    pub at_micros: i64,
    /// The position the book held.
    pub position: Num,
    /// What that position had cost, by unit.
    pub basis: Basis,
    /// What the venue settled. **`None` is awaiting settlement**: what it
    /// realised is not known, and is not zero.
    pub settlement: Option<Settled>,
}

/// An option's settlement, as the venue stated it.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
pub struct Settled {
    /// The position settled, signed as held.
    pub amount: Num,
    /// What the account received, negative where it paid.
    pub value: Num,
}

/// One book, as reported.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct BookReport {
    /// The dex.
    pub dex: Option<String>,
    /// The instrument.
    pub ticker: String,
    /// Signed position. Absent for a poisoned book.
    pub position: Option<Num>,
    /// The basis.
    pub basis: Basis,
    /// Realised P&L, excluding [`REALISED_EXCLUDES`].
    pub realised: Num,
    /// Reducing fills whose realised P&L the fold could not know (inherited basis).
    pub realised_not_held: u32,
    /// Fees paid; absent while any fill's fee is unrecorded.
    pub fees: Option<Num>,
    /// Funding, as the venue signs it: negative when paid.
    pub funding: Num,
    /// The fill that poisoned this book, where one did: its trade and order.
    pub poisoned_by: Option<(String, String)>,
    /// Fills counted after the poisoning, never applied.
    pub after_poison: u32,
}

/// What an account's ledger updates moved in and out of one dex's perp margin.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct CashFlow {
    /// The sum of known effects.
    pub usdc: Num,
    /// Updates whose effect is unknown: while non-zero, `usdc` is partial.
    pub unknown: u32,
}

/// One account, folded and checked.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct AccountFold {
    /// Every book.
    pub books: Vec<BookReport>,
    /// What realised excludes.
    pub realised_excludes: &'static [&'static str],
    /// Continuity breaks.
    pub breaks: Vec<Break>,
    /// Realised skews.
    pub skews: Vec<Skew>,
    /// Realised checks that agreed.
    pub realised_agreements: u64,
    /// Snapshot differences.
    pub snapshot_differences: Vec<SnapshotDifference>,
    /// Snapshot checks that agreed.
    pub snapshot_agreements: u64,
    /// Per dex (`""` is the main one).
    pub cash: BTreeMap<String, CashFlow>,
    /// Spot fills, not folded: a spot trade moves no perp position, and a
    /// book of one would read as a difference from every snapshot.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub spot_fills: u32,
    /// Why no equity figure is composed. Always stated: a composed equity
    /// needs a mark, which the venue's snapshot does not carry.
    pub equity_not_held: Vec<String>,
    /// Liquidations applied to the books: each a taking that stated the
    /// amount taken of each instrument.
    #[serde(default, skip_serializing_if = "is_zero_u64")]
    pub liquidations_applied: u64,
    /// Liquidations that stated no amounts, and changed no book.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub liquidation_breaks: Vec<LiquidationBreak>,
    /// Options held to expiry, each settled or awaiting settlement, by
    /// expiry.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub expired: Vec<Expired>,
    /// **What the record shows moved into the account less what moved out**,
    /// per token (`USDC` where the venue names none): deposits, withdrawals
    /// and transfers, by their stated amount and direction
    /// (`capture-liquidations-and-transfers`, design D7).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub net_transfers: BTreeMap<String, Num>,
    /// The venue's newest stated value of the account, and when it stated it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stated_value: Option<StatedValue>,
    /// **Derived, and nowhere else**: the stated value less the net
    /// transfers. It is not the venue's PnL, and is absent unless every
    /// movement is in USDC, which the value is stated in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_less_net_transfers: Option<Num>,
    /// Why the two figures above are incomplete, where they are: a movement
    /// without a direction or an amount, a second token, a history that does
    /// not reach the account's start. Empty where nothing says so.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub net_transfers_incomplete: Vec<String>,
}

/// An account's value as its venue stated it.
#[derive(Debug, Clone, Copy, PartialEq, serde::Serialize)]
pub struct StatedValue {
    /// When: the venue's time, or the read's where it states none.
    pub at_micros: i64,
    /// The value.
    pub value: Num,
}

impl AccountFold {
    /// State the value the venue gives, where the fold's own rows carried
    /// none newer, and derive the value less net transfers from it. `reason`
    /// is why the transfers are incomplete from outside the fold (their
    /// reach), where they are.
    pub fn conclude(&mut self, value: Option<StatedValue>, reason: Option<String>) {
        if let Some(value) = value
            && self
                .stated_value
                .is_none_or(|held| held.at_micros < value.at_micros)
        {
            self.stated_value = Some(value);
        }
        if let Some(reason) = reason
            && !self.net_transfers_incomplete.contains(&reason)
        {
            self.net_transfers_incomplete.push(reason);
        }
        let others: Vec<&String> = self
            .net_transfers
            .keys()
            .filter(|token| token.as_str() != VALUE_TOKEN)
            .collect();
        if !others.is_empty() {
            let reason = format!(
                "movements in {}: the value is stated in {VALUE_TOKEN}, and no price is held to net another token",
                others
                    .iter()
                    .map(|t| t.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
            if !self.net_transfers_incomplete.contains(&reason) {
                self.net_transfers_incomplete.push(reason);
            }
            self.value_less_net_transfers = None;
            return;
        }
        self.value_less_net_transfers = self.stated_value.map(|stated| {
            stated.value
                - self
                    .net_transfers
                    .get(VALUE_TOKEN)
                    .copied()
                    .unwrap_or(Num::ZERO)
        });
    }
}

/// Why an account's net transfers are incomplete for the reach of the
/// movements held ([`crate::ledger::events::movements_reach`]), where they
/// are: `None` for a history nothing contradicts.
pub fn movements_incomplete(reach: galata_wire::Reach) -> Option<String> {
    match reach {
        galata_wire::Reach::Consistent => None,
        galata_wire::Reach::Lost => {
            Some("the movements held do not reach the account's start".to_string())
        }
        _ => Some("the reach of the movements held is not known".to_string()),
    }
}

/// The token an account's value is stated in, and a movement naming no token
/// is in.
pub const VALUE_TOKEN: &str = "USDC";

fn is_zero_u64(n: &u64) -> bool {
    *n == 0
}

/// Every polled account, folded: the report the ledger writes after each
/// events pass. **A cache**: deleting it loses nothing, and the next pass
/// writes it again.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize)]
pub struct FoldReport {
    /// Which venue.
    pub venue: String,
    /// When it was folded.
    pub at_micros: i64,
    /// The tolerances it was checked at.
    pub position_tolerance: Num,
    /// The relative tolerance.
    pub relative_tolerance: Num,
    /// By alias.
    pub accounts: BTreeMap<String, AccountFold>,
    /// Accounts whose record would not read this pass, by alias: left out of
    /// `accounts` rather than reported as empty.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unread: Vec<String>,
}

/// The kinds a fold reads.
pub const FOLD_KINDS: [galata_wire::Kind; 9] = [
    galata_wire::Kind::Fills,
    galata_wire::Kind::FundingPayments,
    galata_wire::Kind::LedgerUpdates,
    galata_wire::Kind::Margin,
    galata_wire::Kind::Positions,
    // A liquidation's takings, and a venue read by wallet's snapshots
    // (`capture-liquidations-and-transfers`, design D6).
    galata_wire::Kind::Liquidations,
    galata_wire::Kind::OptionSettlements,
    galata_wire::Kind::MarginState,
    galata_wire::Kind::PositionState,
];

/// A book's dex and market: a fill names its market as text, a position as a
/// ticker, and the two meet as text.
type Key = (Option<String>, String);

fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// Whether a fill is a perp's. Hyperliquid names a spot pair `@107` or
/// `PURR/USDC`, which no ticker can hold; a perp's market always can.
fn is_perp(fill: &Fill) -> bool {
    Ticker::new(fill.market.as_str()).is_ok()
}

fn signed(fill: &Fill) -> Num {
    match fill.side {
        Side::Bid => fill.size,
        Side::Ask => -fill.size,
    }
}

fn within(difference: Num, scale: Num, relative: Num) -> bool {
    difference.abs() <= (scale.abs() * relative)
}

/// Fold one account's rows: its fills, funding payments, ledger updates and
/// margin/position snapshots, as `ledger::events::read` returns them.
///
/// The whole record at once: [`Folder`] applied to every row, then reported.
pub fn fold(rows: &[Envelope], tolerances: &Tolerances) -> AccountFold {
    let mut folder = Folder::new(*tolerances);
    folder.apply(rows);
    folder.report()
}

/// The order a fold takes rows in: venue time, snapshots after the fills of
/// the same moment, then receipt, then **a moment's margin rows before its
/// positions**. A snapshot's rows share one venue time per dex, and are
/// compared as a set by the margin row, which looks ahead at the positions of
/// its moment: so the order may not rest on the order rows were handed over
/// in (it did, until `bound-ledger-memory` folded in batches).
pub fn fold_order(e: &Envelope) -> (i64, bool, i64, bool) {
    let snapshot = matches!(
        e.event,
        Event::Margin(_) | Event::Position(_) | Event::MarginState(_) | Event::PositionState(_)
    );
    (
        e.at_micros.unwrap_or(e.recv_micros),
        snapshot,
        e.recv_micros,
        matches!(e.event, Event::Position(_) | Event::PositionState(_)),
    )
}

/// **One account's fold, kept between passes** (`bound-ledger-memory`, D3):
/// its books, its running report and each dex's margin mode. Rows are applied
/// as they settle ([`crate::ledger::events::History`]), each once, and a
/// report can be taken at any time. Applying a record in consecutive batches,
/// each in fold order and none reaching back before the last, is the same as
/// folding it whole.
#[derive(Debug, Clone)]
pub struct Folder {
    tolerances: Tolerances,
    books: BTreeMap<Key, Book>,
    out: AccountFold,
    modes: BTreeMap<String, AccountMode>,
}

impl Folder {
    /// An account with nothing folded yet.
    pub fn new(tolerances: Tolerances) -> Folder {
        Folder {
            tolerances,
            books: BTreeMap::new(),
            out: AccountFold {
                realised_excludes: REALISED_EXCLUDES,
                ..AccountFold::default()
            },
            modes: BTreeMap::new(),
        }
    }

    /// The tolerances it checks at.
    pub fn tolerances(&self) -> &Tolerances {
        &self.tolerances
    }

    /// Fold `rows`, in fold order ([`fold_order`]), into the books.
    pub fn apply(&mut self, rows: &[Envelope]) {
        let mut ordered: Vec<&Envelope> = rows.iter().collect();
        ordered.sort_by_key(|e| fold_order(e));
        let tolerances = self.tolerances;
        let books = &mut self.books;
        let out = &mut self.out;
        let modes = &mut self.modes;
        apply_ordered(books, out, modes, &ordered, &tolerances);
    }

    /// Whether an option that expired after `since_micros` has no settlement.
    pub fn awaits_settlement(&self, since_micros: i64) -> bool {
        self.out
            .expired
            .iter()
            .any(|e| e.settlement.is_none() && e.at_micros > since_micros)
    }

    /// The report as of every row applied so far.
    pub fn report(&self) -> AccountFold {
        let mut out = self.out.clone();
        // A settlement and a snapshot may close them in either order.
        out.expired
            .sort_by(|a, b| (a.at_micros, &a.ticker).cmp(&(b.at_micros, &b.ticker)));
        for ((dex, ticker), book) in &self.books {
            out.books.push(BookReport {
                dex: dex.clone(),
                ticker: ticker.to_string(),
                position: book.poisoned_by.is_none().then_some(book.position),
                basis: book.basis(),
                realised: book.realised,
                realised_not_held: book.realised_not_held,
                fees: (book.fees_unrecorded == 0).then_some(book.fees),
                funding: book.funding,
                poisoned_by: book.poisoned_by.clone(),
                after_poison: book.after_poison,
            });
        }
        out.equity_not_held.push(
            "no mark: the venue's snapshot carries none, and unrealised P&L without a mark is absent"
                .to_string(),
        );
        for (dex, mode) in &self.modes {
            if let Some(reason) = mode.equity_not_held() {
                out.equity_not_held.push(format!("dex {dex:?}: {reason}"));
            }
        }
        out
    }
}

fn apply_ordered(
    books: &mut BTreeMap<Key, Book>,
    out: &mut AccountFold,
    modes: &mut BTreeMap<String, AccountMode>,
    ordered: &[&Envelope],
    tolerances: &Tolerances,
) {
    let mut i = 0;
    while i < ordered.len() {
        let row = ordered[i];
        match &row.event {
            Event::Fill(fill) if !is_perp(fill) => out.spot_fills += 1,
            Event::Fill(fill) => apply(books, out, row, fill, tolerances),
            Event::FundingPayment(p) => {
                books
                    .entry((p.dex.clone(), p.ticker.to_string()))
                    .or_default()
                    .funding += p.usdc;
            }
            Event::LedgerUpdate(u) => {
                match &u.effect {
                    Effect::Known(effects) => {
                        for e in effects {
                            out.cash
                                .entry(e.dex.clone().unwrap_or_default())
                                .or_default()
                                .usdc += e.usdc;
                        }
                    }
                    Effect::Unknown => {
                        out.cash.entry(String::new()).or_default().unknown += 1;
                    }
                }
                net_transfer(out, u);
            }
            Event::Liquidation(l) => liquidate(books, out, row, l),
            Event::OptionSettlement(s) => settle(books, out, s, tolerances),
            // **A venue read by wallet's snapshot** (Derive): the margin row,
            // then the positions sharing its moment. Positions only: the
            // venue's average price keeps the whole original cost against a
            // position a liquidation cut, so it is no basis to check.
            Event::MarginState(m) => {
                let at = row.at_micros.unwrap_or(row.recv_micros);
                if let Some(value) = m.value
                    && out.stated_value.is_none_or(|held| held.at_micros <= at)
                {
                    out.stated_value = Some(StatedValue {
                        at_micros: at,
                        value,
                    });
                }
                let mut held: BTreeMap<String, (Num, Option<Num>)> = BTreeMap::new();
                let mut j = i + 1;
                while j < ordered.len()
                    && ordered[j].at_micros.unwrap_or(ordered[j].recv_micros) == at
                {
                    if let Event::PositionState(p) = &ordered[j].event
                        && let Some(amount) = p.amount
                    {
                        held.insert(p.instrument.clone(), (amount, None));
                    }
                    j += 1;
                }
                expire(books, out, at, &held);
                check_snapshot(books, out, &None, at, &held, tolerances);
            }
            Event::Margin(m) => {
                let dex = m.dex.clone();
                modes.insert(dex.clone().unwrap_or_default(), m.mode);
                // The positions of this snapshot: the rows sharing its venue
                // time and dex that follow it.
                let at = row.at_micros.unwrap_or(row.recv_micros);
                let mut held: BTreeMap<String, (Num, Option<Num>)> = BTreeMap::new();
                let mut j = i + 1;
                while j < ordered.len()
                    && ordered[j].at_micros.unwrap_or(ordered[j].recv_micros) == at
                {
                    if let Event::Position(p) = &ordered[j].event
                        && p.dex == dex
                    {
                        held.insert(p.ticker.to_string(), (p.size, p.entry_price));
                    }
                    j += 1;
                }
                check_snapshot(books, out, &dex, at, &held, tolerances);
            }
            _ => {}
        }
        i += 1;
    }
}

fn apply(
    books: &mut BTreeMap<Key, Book>,
    out: &mut AccountFold,
    row: &Envelope,
    fill: &Fill,
    tolerances: &Tolerances,
) {
    let key = (fill.dex.clone(), fill.market.clone());
    let book = books.entry(key).or_default();
    // **The first fill, not the first row.** A funding payment ahead of the
    // first held fill — exactly when the fill history starts mid-position —
    // makes the book first, and must not turn the anchor into a break.
    let fresh = book.seen.is_empty();
    let id = (fill.trade_id.clone(), fill.order_id.clone());

    if book.poisoned_by.is_some() {
        book.after_poison = book.after_poison.saturating_add(1);
        return;
    }
    if !book.seen.insert(id.clone()) {
        return;
    }
    if fill.size.is_zero() || fill.price <= Num::ZERO {
        book.poisoned_by = Some(id);
        return;
    }
    match fill.fee {
        Some(fee) => book.fees += fee,
        None => book.fees_unrecorded += 1,
    }

    // The anchor, and continuity: the venue says what the position was.
    if let Some(stated) = fill.start_position {
        if fresh {
            book.position = stated;
            book.basis = Some(if stated.is_zero() {
                Basis::Flat
            } else {
                Basis::Unknown
            });
        } else if (book.position - stated).abs() > tolerances.position {
            out.breaks.push(Break {
                dex: fill.dex.clone(),
                ticker: fill.market.clone(),
                trade_id: fill.trade_id.clone(),
                order_id: fill.order_id.clone(),
                at_micros: row.at_micros,
                folded: book.position,
                stated,
            });
            book.position = stated;
            book.basis = Some(if stated.is_zero() {
                Basis::Flat
            } else {
                Basis::Unknown
            });
        }
    }

    let quantity = signed(fill);
    let position = book.position;
    let price = fill.price;
    let same_side =
        position.is_zero() || position.is_sign_positive() == quantity.is_sign_positive();

    if same_side {
        book.basis = Some(match book.basis() {
            Basis::Flat => Basis::Known(price),
            Basis::Known(basis) => {
                let (open, added) = (position.abs(), quantity.abs());
                Basis::Known((open * basis + added * price) / (open + added))
            }
            Basis::Unknown => Basis::Unknown,
        });
        book.position = position + quantity;
        return;
    }

    let closing = quantity.abs().min(position.abs());
    let direction = if position.is_sign_positive() {
        Num::ONE
    } else {
        -Num::ONE
    };
    match book.basis() {
        Basis::Known(basis) => {
            let realised = closing * (price - basis) * direction;
            book.realised += realised;
            if let Some(stated) = fill.closed_pnl {
                let difference = stated - realised;
                if within(difference, closing * price, tolerances.relative) {
                    out.realised_agreements += 1;
                } else {
                    out.skews.push(Skew {
                        dex: fill.dex.clone(),
                        ticker: fill.market.clone(),
                        trade_id: fill.trade_id.clone(),
                        order_id: fill.order_id.clone(),
                        folded: realised,
                        stated,
                        difference,
                    });
                }
            }
        }
        _ => book.realised_not_held += 1,
    }
    book.position = position + quantity;
    if book.position.is_zero() {
        book.basis = Some(Basis::Flat);
    } else if book.position.is_sign_positive() != position.is_sign_positive() {
        // A flip realised the whole old position; the rest opens here.
        book.basis = Some(Basis::Known(price));
    }
}

/// A movement into or out of the account, summed by token. One that states
/// neither an amount nor a direction moved nothing across the account's edge
/// (a transfer between its own classes, a type that names no token); one
/// that states only one of them leaves the sum incomplete, by its type.
fn net_transfer(out: &mut AccountFold, update: &galata_wire::LedgerUpdate) {
    let signed = match (update.amount, update.direction) {
        (None, None) => return,
        (Some(amount), Some(galata_wire::Direction::In)) => amount,
        (Some(amount), Some(galata_wire::Direction::Out)) => -amount,
        (amount, _) => {
            let reason = format!(
                "a {} states no {}",
                update.kind,
                if amount.is_none() {
                    "amount"
                } else {
                    "direction"
                }
            );
            if !out.net_transfers_incomplete.contains(&reason) {
                out.net_transfers_incomplete.push(reason);
            }
            return;
        }
    };
    let token = update
        .token
        .clone()
        .unwrap_or_else(|| VALUE_TOKEN.to_string());
    *out.net_transfers.entry(token).or_default() += signed;
}

/// **A liquidation, applied** (design D6). A taking that names the fills
/// that carried it out changes nothing: those fills are applied as fills. A
/// taking that states the change in each instrument moves each book by it,
/// with no fill: the basis of what remains is unchanged, and what was
/// realised is the venue's where it states it, and not held where it does
/// not. One that states no amounts is a break, and changes no book. An
/// opening takes nothing.
fn liquidate(
    books: &mut BTreeMap<Key, Book>,
    out: &mut AccountFold,
    row: &Envelope,
    liquidation: &galata_wire::Liquidation,
) {
    if liquidation.phase != galata_wire::LiquidationPhase::Taken
        || !liquidation.trade_ids.is_empty()
    {
        return;
    }
    if liquidation.positions.is_empty() {
        // Cash alone taken is no change to a position. Nothing stated at
        // all is a share taken of books the fold cannot name.
        if liquidation.collateral.is_empty() {
            out.liquidation_breaks.push(LiquidationBreak {
                id: liquidation.id.clone(),
                at_micros: row.at_micros,
                share: liquidation.share,
            });
        }
        return;
    }
    out.liquidations_applied += 1;
    for entry in &liquidation.positions {
        let book = books
            .entry((entry.dex.clone(), entry.market.clone()))
            .or_default();
        if book.poisoned_by.is_some() {
            continue;
        }
        book.position += entry.amount;
        match entry.realised_pnl {
            Some(realised) => book.realised += realised,
            None => book.realised_not_held += 1,
        }
        if book.position.is_zero() {
            book.basis = Some(Basis::Flat);
        }
    }
}

/// When an option named as Derive names one (`ETH-20261225-4000-C`) expires,
/// in microseconds: 08:00 UTC on its date. `None` for any other name.
fn option_expiry_micros(instrument: &str) -> Option<i64> {
    let mut parts = instrument.split('-');
    let (_, date, _, right) = (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() || !matches!(right, "C" | "P") || date.len() != 8 {
        return None;
    }
    let (y, m, d): (i64, i64, i64) = (
        date[..4].parse().ok()?,
        date[4..6].parse().ok()?,
        date[6..].parse().ok()?,
    );
    if !(1..=12).contains(&m) || !(1..=31).contains(&d) {
        return None;
    }
    // Days from the civil date (Howard Hinnant's algorithm).
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y.rem_euclid(400);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    Some((days * 86_400 + 8 * 3_600) * 1_000_000)
}

/// Close the book of every option past its expiry that the snapshot no
/// longer holds: it expired, and is not a difference.
fn expire(
    books: &mut BTreeMap<Key, Book>,
    out: &mut AccountFold,
    at: i64,
    held: &BTreeMap<String, (Num, Option<Num>)>,
) {
    for ((dex, ticker), book) in books.iter_mut() {
        if dex.is_some()
            || book.position.is_zero()
            || book.poisoned_by.is_some()
            || held.contains_key(ticker)
        {
            continue;
        }
        let Some(expiry) = option_expiry_micros(ticker).filter(|expiry| *expiry <= at) else {
            continue;
        };
        out.expired.push(Expired {
            ticker: ticker.clone(),
            at_micros: expiry,
            position: book.position,
            basis: book.basis(),
            settlement: None,
        });
        book.position = Num::ZERO;
        book.basis = Some(Basis::Flat);
        // Until its settlement is read.
        book.realised_not_held += 1;
    }
}

/// **An option's settlement**, whichever is read first: it, or the snapshot
/// that no longer holds the option. The book closes for the value stated, and
/// what that realised is held where the book held the amount settled at a
/// known cost.
fn settle(
    books: &mut BTreeMap<Key, Book>,
    out: &mut AccountFold,
    s: &galata_wire::OptionSettlement,
    tolerances: &Tolerances,
) {
    let book = books.entry((None, s.instrument.clone())).or_default();
    let at = out.expired.iter().position(|e| e.ticker == s.instrument);
    let at = at.unwrap_or_else(|| {
        let poisoned = book.poisoned_by.is_some();
        out.expired.push(Expired {
            ticker: s.instrument.clone(),
            at_micros: s.expiry_micros,
            position: book.position,
            basis: if poisoned {
                Basis::Unknown
            } else {
                book.basis()
            },
            settlement: None,
        });
        if !poisoned {
            book.position = Num::ZERO;
            book.basis = Some(Basis::Flat);
        }
        book.realised_not_held += 1;
        out.expired.len() - 1
    });
    let expired = &mut out.expired[at];
    if expired.settlement.is_some() {
        return;
    }
    expired.settlement = Some(Settled {
        amount: s.amount,
        value: s.value,
    });
    if let Basis::Known(basis) = expired.basis
        && (expired.position - s.amount).abs() <= tolerances.position
    {
        book.realised += s.value - s.amount * basis;
        book.realised_not_held -= 1;
    }
}

fn check_snapshot(
    books: &BTreeMap<Key, Book>,
    out: &mut AccountFold,
    dex: &Option<String>,
    at: i64,
    held: &BTreeMap<String, (Num, Option<Num>)>,
    tolerances: &Tolerances,
) {
    let mut tickers: BTreeSet<&String> = held.keys().collect();
    tickers.extend(
        books
            .iter()
            .filter(|((d, _), b)| d == dex && b.poisoned_by.is_none() && !b.position.is_zero())
            .map(|((_, t), _)| t),
    );
    for ticker in tickers {
        // Settled, and still in a snapshot read as it expired.
        if out
            .expired
            .iter()
            .any(|e| e.ticker == *ticker && e.settlement.is_some() && e.at_micros <= at)
        {
            continue;
        }
        let book = books
            .get(&(dex.clone(), ticker.clone()))
            .filter(|b| b.poisoned_by.is_none());
        let folded = book.map(|b| b.position).unwrap_or(Num::ZERO);
        let stated = held.get(ticker).map(|(size, _)| *size).unwrap_or(Num::ZERO);
        if (folded - stated).abs() <= tolerances.position {
            out.snapshot_agreements += 1;
        } else {
            out.snapshot_differences.push(SnapshotDifference {
                dex: dex.clone(),
                ticker: ticker.to_string(),
                at_micros: at,
                quantity: "position",
                folded: book.map(|b| b.position),
                stated: held.get(ticker).map(|(size, _)| *size),
            });
            continue;
        }
        if let (Some(Basis::Known(basis)), Some((_, Some(entry)))) =
            (book.map(Book::basis), held.get(ticker))
        {
            if within(basis - entry, *entry, tolerances.relative) {
                out.snapshot_agreements += 1;
            } else {
                out.snapshot_differences.push(SnapshotDifference {
                    dex: dex.clone(),
                    ticker: ticker.to_string(),
                    at_micros: at,
                    quantity: "basis",
                    folded: Some(basis),
                    stated: Some(*entry),
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::{Account, Margin, Position, Venue};
    use std::str::FromStr;

    fn n(s: &str) -> Num {
        Num::from_str(s).unwrap()
    }
    fn tol() -> Tolerances {
        Tolerances {
            position: n("0"),
            relative: n("0.00002"),
        }
    }
    fn env(at: i64, event: Event) -> Envelope {
        Envelope::for_account(
            Venue::new("hyperliquid").unwrap(),
            Account::new("acct").unwrap(),
            Some(at),
            at,
            event,
        )
    }
    /// A fill: `size` signed (buy positive), at `price`, stating `start`.
    fn fill(id: u64, at: i64, size: &str, price: &str, start: &str) -> Envelope {
        let signed = n(size);
        env(
            at,
            Event::Fill(Fill {
                instrument_venue: None,
                dex: None,
                market: "BTC".into(),
                side: if signed.is_sign_positive() {
                    Side::Bid
                } else {
                    Side::Ask
                },
                price: n(price),
                size: signed.abs(),
                start_position: Some(n(start)),
                direction: None,
                closed_pnl: None,
                fee: Some(n("0")),
                fee_token: None,
                builder_fee: None,
                crossed: None,
                order_id: id.to_string(),
                trade_id: id.to_string(),
                twap_id: None,
                liquidated: None,
                fill_model: None,
                package: None,
                is_transfer: None,
            }),
        )
    }
    fn with_pnl(mut e: Envelope, pnl: &str) -> Envelope {
        if let Event::Fill(f) = &mut e.event {
            f.closed_pnl = Some(n(pnl));
        }
        e
    }
    fn book(f: &AccountFold) -> &BookReport {
        &f.books[0]
    }

    #[test]
    fn a_spot_fill_is_counted_and_not_folded() {
        // A spot buy of `@107` moves no perp position: folded, it would open a
        // book every snapshot reads as a difference.
        let mut spot = fill(9, 1, "10", "2.5", "0");
        if let Event::Fill(f) = &mut spot.event {
            f.market = "@107".into();
        }
        let f = fold(&[spot, fill(1, 2, "1", "100", "0")], &tol());
        assert_eq!(f.spot_fills, 1);
        assert_eq!(f.books.len(), 1, "the perp's book only");
        assert_eq!(f.books[0].ticker, "BTC");
    }

    #[test]
    fn funding_before_the_first_fill_does_not_turn_the_anchor_into_a_break() {
        // The fill history starts mid-position: the venue paid funding on a
        // position opened before the earliest fill it still holds.
        let paid = env(
            1,
            Event::FundingPayment(galata_wire::FundingPayment {
                dex: None,
                ticker: Ticker::new("BTC").unwrap(),
                usdc: n("-0.1"),
                size: Some(n("5")),
                rate: Some(n("0.0001")),
                samples: None,
            }),
        );
        let f = fold(&[paid, fill(1, 2, "1", "100", "5")], &tol());
        assert!(f.breaks.is_empty(), "{:?}", f.breaks);
        assert_eq!(book(&f).position, Some(n("6")));
        assert_eq!(book(&f).funding, n("-0.1"));
    }

    #[test]
    fn cost_basis_is_a_weighted_average() {
        let f = fold(
            &[fill(1, 1, "1", "100", "0"), fill(2, 2, "3", "200", "1")],
            &tol(),
        );
        assert_eq!(book(&f).position, Some(n("4")));
        assert_eq!(book(&f).basis, Basis::Known(n("175")));
    }

    #[test]
    fn a_partial_reduction_realises_partially_and_keeps_the_basis() {
        let f = fold(
            &[fill(1, 1, "2", "100", "0"), fill(2, 2, "-1", "110", "2")],
            &tol(),
        );
        assert_eq!(book(&f).realised, n("10"));
        assert_eq!(book(&f).basis, Basis::Known(n("100")));
    }

    #[test]
    fn a_flip_realises_fully_and_opens_at_the_fills_price() {
        let f = fold(
            &[fill(1, 1, "2", "100", "0"), fill(2, 2, "-5", "110", "2")],
            &tol(),
        );
        assert_eq!(book(&f).realised, n("20"));
        assert_eq!(book(&f).position, Some(n("-3")));
        assert_eq!(book(&f).basis, Basis::Known(n("110")));
    }

    #[test]
    fn a_short_reduction_realises_with_the_right_sign() {
        let f = fold(
            &[fill(1, 1, "-2", "100", "0"), fill(2, 2, "1", "90", "-2")],
            &tol(),
        );
        assert_eq!(
            book(&f).realised,
            n("10"),
            "a short bought back lower made money"
        );
    }

    #[test]
    fn flat_has_no_basis() {
        let f = fold(
            &[fill(1, 1, "1", "100", "0"), fill(2, 2, "-1", "100", "1")],
            &tol(),
        );
        assert_eq!(book(&f).basis, Basis::Flat);
    }

    #[test]
    fn a_fill_heard_twice_moves_nothing_twice() {
        let f = fold(
            &[fill(1, 1, "1", "100", "0"), fill(1, 1, "1", "100", "0")],
            &tol(),
        );
        assert_eq!(book(&f).position, Some(n("1")));
    }

    #[test]
    fn an_unrecorded_fee_is_not_a_fee_of_zero() {
        let mut unfeed = fill(2, 2, "1", "100", "1");
        if let Event::Fill(f) = &mut unfeed.event {
            f.fee = None;
        }
        let f = fold(&[fill(1, 1, "1", "100", "0"), unfeed], &tol());
        assert_eq!(book(&f).fees, None);
    }

    #[test]
    fn poisoning_is_scoped_to_its_book_and_nothing_resurrects_it() {
        let mut eth = fill(9, 1, "1", "10", "0");
        if let Event::Fill(f) = &mut eth.event {
            f.market = "ETH".into();
        }
        let f = fold(
            &[
                fill(1, 1, "0", "100", "0"),
                fill(2, 2, "1", "100", "0"),
                eth,
            ],
            &tol(),
        );
        let btc = f.books.iter().find(|b| b.ticker == "BTC").unwrap();
        assert_eq!(btc.poisoned_by, Some(("1".into(), "1".into())));
        assert_eq!(btc.after_poison, 1, "counted, never applied");
        assert_eq!(btc.position, None);
        let eth = f.books.iter().find(|b| b.ticker == "ETH").unwrap();
        assert_eq!(eth.position, Some(n("1")));
    }

    #[test]
    fn history_that_began_mid_position_has_an_unknown_basis() {
        let f = fold(&[fill(1, 1, "-2", "110", "5")], &tol());
        assert_eq!(book(&f).position, Some(n("3")), "opens at the venue's 5");
        assert_eq!(book(&f).basis, Basis::Unknown);
        assert_eq!(book(&f).realised_not_held, 1);
        assert_eq!(book(&f).realised, n("0"));
    }

    #[test]
    fn flat_makes_everything_known() {
        let f = fold(
            &[
                fill(1, 1, "-5", "110", "5"),
                fill(2, 2, "2", "100", "0"),
                fill(3, 3, "-2", "120", "2"),
            ],
            &tol(),
        );
        assert_eq!(book(&f).realised, n("40"), "known again after flat");
        assert_eq!(book(&f).realised_not_held, 1);
    }

    #[test]
    fn a_missing_fill_is_found_at_the_fill_after_it() {
        let f = fold(
            &[fill(1, 1, "2", "100", "0"), fill(3, 3, "1", "100", "3")],
            &tol(),
        );
        assert_eq!(f.breaks.len(), 1);
        let b = &f.breaks[0];
        assert_eq!(
            (b.trade_id.as_str(), b.folded, b.stated),
            ("3", n("2"), n("3"))
        );
        assert_eq!(
            book(&f).position,
            Some(n("4")),
            "continues from the venue's 3"
        );
        assert_eq!(book(&f).basis, Basis::Unknown);
    }

    #[test]
    fn rounding_within_the_tolerance_is_agreement() {
        // Measured: the fold realised 16.895924 and the venue stated 16.89658.
        let f = fold(
            &[
                fill(1, 1, "1", "8000", "0"),
                with_pnl(fill(2, 2, "-1", "8016.895924", "1"), "16.89658"),
            ],
            &tol(),
        );
        assert!(f.skews.is_empty(), "{:?}", f.skews);
        assert_eq!(f.realised_agreements, 1);
    }

    #[test]
    fn a_zero_tolerance_reports_every_difference() {
        let exact = Tolerances {
            position: n("0"),
            relative: n("0"),
        };
        let f = fold(
            &[
                fill(1, 1, "1", "8000", "0"),
                with_pnl(fill(2, 2, "-1", "8016.895924", "1"), "16.89658"),
            ],
            &exact,
        );
        assert_eq!(f.skews.len(), 1);
        assert_eq!(f.skews[0].difference, n("0.000656"));
    }

    // ---- capture-liquidations-and-transfers ---------------------------------

    const CALL: &str = "ETH-20261225-4000-C";
    const PUT: &str = "ETH-20261225-3000-P";
    const PERP: &str = "ETH-PERP";
    const OLD: &str = "ETH-20261127-3500-C";
    /// 2026-12-01 00:00 UTC, in microseconds: after `OLD` expired, before
    /// `CALL` does.
    const DEC_1: i64 = 1_796_083_200_000_000;

    /// A fill as Derive states one: no start position.
    fn trade(id: u64, at: i64, market: &str, size: &str, price: &str) -> Envelope {
        let mut row = fill(id, at, size, price, "0");
        if let Event::Fill(f) = &mut row.event {
            f.market = market.into();
            f.start_position = None;
        }
        row
    }

    /// A wallet venue's snapshot of one subaccount: its margin row, stating
    /// `value`, and a position row for each instrument held.
    fn state(at: i64, value: Option<&str>, positions: &[(&str, &str)]) -> Vec<Envelope> {
        let margin: galata_wire::MarginState = serde_json::from_value(serde_json::json!({
            "margin_type": null, "manager": null, "risk_universe": null,
            "value": value, "initial_margin": null, "maintenance_margin": null,
            "positions_value": null, "collateral_value": null,
            "open_orders_margin": null, "under_liquidation": false,
        }))
        .unwrap();
        let mut rows = vec![env(at, Event::MarginState(margin))];
        for (instrument, amount) in positions {
            let position: galata_wire::PositionState = serde_json::from_value(serde_json::json!({
                "instrument": instrument, "instrument_type": null, "amount": amount,
                // The venue's average keeps the whole original cost: never
                // compared.
                "average_price": "999", "mark_price": null, "mark_value": null,
                "unrealised_pnl": null, "delta": null, "gamma": null, "theta": null,
                "vega": null, "initial_margin": null, "maintenance_margin": null,
                "liquidation_price": null, "cumulative_funding": null,
            }))
            .unwrap();
            rows.push(env(at, Event::PositionState(position)));
        }
        rows
    }

    fn taking(at: i64, id: &str, share: &str, positions: &[(&str, &str)]) -> Envelope {
        let entry = |(market, amount): &(&str, &str)| galata_wire::LiquidationEntry {
            dex: None,
            market: market.to_string(),
            amount: n(amount),
            price: None,
            realised_pnl: None,
        };
        env(
            at,
            Event::Liquidation(galata_wire::Liquidation {
                phase: galata_wire::LiquidationPhase::Taken,
                id: id.into(),
                auction: Some("1".into()),
                method: None,
                share: Some(n(share)),
                cash: Some(n("3")),
                fee: None,
                discount: None,
                realised_pnl: None,
                notional: None,
                account_value: None,
                positions: positions.iter().map(entry).collect(),
                collateral: if positions.is_empty() {
                    Vec::new()
                } else {
                    vec![entry(&("USDC", "-10"))]
                },
                trade_ids: Vec::new(),
            }),
        )
    }

    fn position_of(report: &AccountFold, ticker: &str) -> Num {
        report
            .books
            .iter()
            .find(|b| b.ticker == ticker)
            .and_then(|b| b.position)
            .unwrap()
    }

    /// `account-ledger`: a share of every position is taken, with no fill.
    #[test]
    fn a_taking_moves_each_book_by_what_it_states_and_the_snapshot_after_agrees() {
        let mut rows = vec![
            trade(1, 10, CALL, "-10", "5"),
            trade(2, 11, PUT, "5", "4"),
            trade(3, 12, PERP, "-1", "3000"),
            taking(
                DEC_1,
                "op-1",
                "0.1",
                &[(CALL, "1"), (PUT, "-0.5"), (PERP, "0.1")],
            ),
        ];
        rows.extend(state(
            DEC_1 + 5,
            None,
            &[(CALL, "-9"), (PUT, "4.5"), (PERP, "-0.9")],
        ));
        let report = fold(&rows, &tol());
        // Nine tenths of each, with no fill applied.
        assert_eq!(position_of(&report, CALL), n("-9"));
        assert_eq!(position_of(&report, PUT), n("4.5"));
        assert_eq!(position_of(&report, PERP), n("-0.9"));
        assert_eq!(report.liquidations_applied, 1);
        assert!(report.liquidation_breaks.is_empty());
        // The basis of what remains is unchanged, and what was realised is
        // not held: the venue stated none.
        let call = report.books.iter().find(|b| b.ticker == CALL).unwrap();
        assert_eq!(call.basis, Basis::Known(n("5")));
        assert_eq!(call.realised_not_held, 1);
        assert_eq!(call.realised, n("0"));
        // The cash slice is no book.
        assert!(report.books.iter().all(|b| b.ticker != "USDC"));
        // The snapshot after it agrees, a position each; the venue's average
        // price is not checked.
        assert_eq!(report.snapshot_agreements, 3);
        assert!(report.snapshot_differences.is_empty(), "{report:?}");
    }

    #[test]
    fn a_position_that_shrank_with_nothing_recorded_is_a_difference_with_both_figures() {
        let mut rows = vec![trade(1, 10, CALL, "-10", "5")];
        rows.extend(state(DEC_1, None, &[(CALL, "-9")]));
        let report = fold(&rows, &tol());
        assert_eq!(report.snapshot_agreements, 0);
        assert_eq!(
            report.snapshot_differences,
            vec![SnapshotDifference {
                dex: None,
                ticker: CALL.into(),
                at_micros: DEC_1,
                quantity: "position",
                folded: Some(n("-10")),
                stated: Some(n("-9")),
            }]
        );
    }

    #[test]
    fn a_liquidation_naming_its_fills_changes_no_book_again() {
        // Hyperliquid: the fills are applied as fills.
        let mut named = taking(21, "BTC:21", "0", &[("BTC", "-1")]);
        if let Event::Liquidation(l) = &mut named.event {
            l.trade_ids = vec!["2".into()];
            l.share = None;
        }
        let rows = [
            fill(1, 20, "1", "100", "0"),
            fill(2, 21, "-1", "90", "1"),
            named,
        ];
        let report = fold(&rows, &tol());
        assert_eq!(position_of(&report, "BTC"), n("0"), "once, by the fill");
        assert_eq!(report.liquidations_applied, 0);
        // An opening takes nothing either.
        let mut opening = taking(30, "1", "0", &[]);
        if let Event::Liquidation(l) = &mut opening.event {
            l.phase = galata_wire::LiquidationPhase::Opened;
        }
        let report = fold(&[fill(1, 20, "1", "100", "0"), opening], &tol());
        assert_eq!(position_of(&report, "BTC"), n("1"));
        assert!(report.liquidation_breaks.is_empty());
    }

    #[test]
    fn a_liquidation_with_no_amounts_is_a_break_and_changes_nothing() {
        let rows = [
            trade(1, 10, CALL, "-10", "5"),
            taking(20, "op-9", "0.1", &[]),
        ];
        let report = fold(&rows, &tol());
        assert_eq!(position_of(&report, CALL), n("-10"), "no assumed share");
        assert_eq!(
            report.liquidation_breaks,
            vec![LiquidationBreak {
                id: "op-9".into(),
                at_micros: Some(20),
                share: Some(n("0.1")),
            }]
        );
        assert_eq!(report.liquidations_applied, 0);
    }

    /// 08:00 UTC on the date in `OLD`'s name.
    const OLD_EXPIRY: i64 = 1_795_766_400_000_000;

    /// `OLD` held to expiry beside an option that is not: agreed with before
    /// it, gone from the snapshot after it.
    fn held_to_expiry() -> Vec<Envelope> {
        let mut rows = vec![trade(1, 10, OLD, "2", "5"), trade(2, 11, CALL, "-10", "5")];
        rows.extend(state(
            1_795_000_000_000_000,
            None,
            &[(OLD, "2"), (CALL, "-10")],
        ));
        rows.extend(state(DEC_1, None, &[(CALL, "-10")]));
        rows
    }

    fn settlement(amount: &str, value: &str) -> Envelope {
        let mut row = env(
            OLD_EXPIRY,
            Event::OptionSettlement(galata_wire::OptionSettlement {
                instrument: OLD.into(),
                expiry_micros: OLD_EXPIRY,
                amount: n(amount),
                settlement_price: Some(n("3507")),
                value: n(value),
                realised_pnl: None,
            }),
        );
        row.recv_micros = DEC_1 + 1;
        row
    }

    fn book_of<'a>(report: &'a AccountFold, ticker: &str) -> &'a BookReport {
        report.books.iter().find(|b| b.ticker == ticker).unwrap()
    }

    #[test]
    fn an_expired_option_awaits_its_settlement_and_is_not_a_difference() {
        assert_eq!(option_expiry_micros(OLD), Some(OLD_EXPIRY));
        assert_eq!(option_expiry_micros(PERP), None);
        assert_eq!(option_expiry_micros("BTC"), None);
        assert_eq!(option_expiry_micros("ETH-20261340-1-C"), None);

        let report = fold(&held_to_expiry(), &tol());
        assert!(report.snapshot_differences.is_empty(), "{report:?}");
        assert_eq!(
            report.expired,
            vec![Expired {
                ticker: OLD.into(),
                at_micros: OLD_EXPIRY,
                position: n("2"),
                basis: Basis::Known(n("5")),
                settlement: None,
            }]
        );
        let old = book_of(&report, OLD);
        assert_eq!(old.position, Some(n("0")));
        assert_eq!(old.realised_not_held, 1, "unknown, and not zero");

        // One not yet expired and absent is a difference, as before.
        let mut rows = vec![trade(2, 11, CALL, "-10", "5")];
        rows.extend(state(DEC_1, None, &[]));
        let report = fold(&rows, &tol());
        assert!(report.expired.is_empty());
        assert_eq!(report.snapshot_differences.len(), 1);
    }

    #[test]
    fn a_settlement_realises_the_expired_option_whichever_is_read_first() {
        let mut rows = held_to_expiry();
        let mut folder = Folder::new(tol());
        folder.apply(&rows);
        assert!(folder.awaits_settlement(OLD_EXPIRY - 1));
        assert!(!folder.awaits_settlement(OLD_EXPIRY), "long ago");
        folder.apply(&[settlement("2", "14")]);
        assert!(!folder.awaits_settlement(0));
        let late = folder.report();
        assert_eq!(late.expired.len(), 1);
        assert_eq!(
            late.expired[0].settlement,
            Some(Settled {
                amount: n("2"),
                value: n("14")
            })
        );
        let old = book_of(&late, OLD);
        assert_eq!((old.realised, old.realised_not_held), (n("4"), 0));

        // In time order the settlement is before the snapshot, and one read
        // at the expiry may still state the option.
        rows.push(settlement("2", "14"));
        assert_eq!(fold(&rows, &tol()), late);
        rows.extend(state(OLD_EXPIRY + 1, None, &[(OLD, "2"), (CALL, "-10")]));
        assert!(fold(&rows, &tol()).snapshot_differences.is_empty());
    }

    #[test]
    fn a_settlement_of_another_amount_or_an_unknown_cost_realises_nothing_known() {
        let mut rows = held_to_expiry();
        rows.push(settlement("3", "21"));
        let report = fold(&rows, &tol());
        let old = book_of(&report, OLD);
        assert_eq!((old.realised, old.realised_not_held), (n("0"), 1));
        assert_eq!(report.expired[0].position, n("2"), "beside what settled");

        // An option no fill of which is held.
        let report = fold(&[settlement("2", "14")], &tol());
        assert_eq!(book_of(&report, OLD).realised_not_held, 1);
    }

    #[test]
    fn each_past_expiry_is_settled_or_listed_as_awaiting() {
        const OLDER: &str = "ETH-20261120-3500-C";
        let mut rows = held_to_expiry();
        rows.push(trade(3, 12, OLDER, "1", "9"));
        rows.extend(state(
            1_795_000_000_000_001,
            None,
            &[(OLDER, "1"), (OLD, "2"), (CALL, "-10")],
        ));
        rows.push(settlement("2", "14"));
        let report = fold(&rows, &tol());
        let listed: Vec<_> = report
            .expired
            .iter()
            .map(|e| (e.ticker.as_str(), e.settlement.is_some()))
            .collect();
        assert_eq!(listed, [(OLDER, false), (OLD, true)]);
    }

    fn movement(
        at: i64,
        kind: &str,
        token: Option<&str>,
        amount: Option<&str>,
        direction: Option<galata_wire::Direction>,
    ) -> Envelope {
        env(
            at,
            Event::LedgerUpdate(galata_wire::LedgerUpdate {
                kind: kind.into(),
                effect: Effect::Known(Vec::new()),
                counterparty: None,
                token: token.map(str::to_string),
                amount: amount.map(n),
                fee: None,
                direction,
                fee_token: None,
            }),
        )
    }

    /// `account-ledger`: net transfers, and the value less them.
    #[test]
    fn two_deposits_and_a_stated_value_give_the_net_and_the_value_less_it() {
        use galata_wire::Direction::{In, Out};
        let mut rows = vec![
            movement(1, "deposit", None, Some("5000"), Some(In)),
            movement(2, "deposit", None, Some("2500"), Some(In)),
        ];
        rows.extend(state(10, Some("1800"), &[]));
        let mut report = fold(&rows, &tol());
        report.conclude(None, None);
        assert_eq!(
            report.net_transfers,
            BTreeMap::from([("USDC".to_string(), n("7500"))])
        );
        assert_eq!(
            report.stated_value,
            Some(StatedValue {
                at_micros: 10,
                value: n("1800")
            })
        );
        assert_eq!(report.value_less_net_transfers, Some(n("-5700")));
        assert!(report.net_transfers_incomplete.is_empty());

        // A withdrawal comes off the net; a transfer inside the account,
        // which states neither an amount nor a direction, is no movement.
        rows.push(movement(3, "withdrawal", None, Some("500"), Some(Out)));
        rows.push(movement(4, "accountClassTransfer", None, None, None));
        let mut report = fold(&rows, &tol());
        // A value the venue's history states later is the newest.
        report.conclude(
            Some(StatedValue {
                at_micros: 20,
                value: n("1900"),
            }),
            None,
        );
        assert_eq!(report.net_transfers["USDC"], n("7000"));
        assert_eq!(report.value_less_net_transfers, Some(n("-5100")));
        assert!(report.net_transfers_incomplete.is_empty());

        // Where the history does not reach the start, both are incomplete.
        let mut report = fold(&rows, &tol());
        report.conclude(None, movements_incomplete(galata_wire::Reach::Lost));
        assert_eq!(report.net_transfers_incomplete.len(), 1);
    }

    #[test]
    fn a_movement_without_a_direction_leaves_the_net_incomplete_by_its_type() {
        use galata_wire::Direction::In;
        let rows = [
            movement(1, "deposit", None, Some("100"), Some(In)),
            movement(2, "vaultDistribution", None, Some("7"), None),
            movement(3, "vaultDistribution", None, Some("8"), None),
            movement(4, "somethingNew", None, None, Some(In)),
        ];
        let mut report = fold(&rows, &tol());
        report.conclude(None, None);
        assert_eq!(report.net_transfers["USDC"], n("100"), "what is known");
        assert_eq!(
            report.net_transfers_incomplete,
            [
                "a vaultDistribution states no direction",
                "a somethingNew states no amount"
            ]
        );
    }

    #[test]
    fn movements_in_two_tokens_are_netted_each_and_the_value_less_them_is_not_stated() {
        use galata_wire::Direction::{In, Out};
        let mut rows = vec![
            movement(1, "deposit", None, Some("100"), Some(In)),
            movement(2, "deposit", Some("ETH"), Some("2"), Some(In)),
            movement(3, "withdrawal", Some("ETH"), Some("0.5"), Some(Out)),
        ];
        rows.extend(state(10, Some("900"), &[]));
        let mut report = fold(&rows, &tol());
        report.conclude(None, None);
        assert_eq!(
            report.net_transfers,
            BTreeMap::from([
                ("ETH".to_string(), n("1.5")),
                ("USDC".to_string(), n("100"))
            ])
        );
        assert_eq!(report.value_less_net_transfers, None);
        assert_eq!(report.net_transfers_incomplete.len(), 1);
        assert!(report.net_transfers_incomplete[0].contains("ETH"));
        // Concluded again, it says so once.
        report.conclude(None, None);
        assert_eq!(report.net_transfers_incomplete.len(), 1);
    }

    fn snapshot(at: i64, positions: &[(&str, &str, &str)], mode: AccountMode) -> Vec<Envelope> {
        let mut rows = vec![env(
            at,
            Event::Margin(Margin {
                dex: None,
                mode,
                equity_not_held: mode.equity_not_held().map(str::to_string),
                account_value: None,
                total_notional: None,
                total_raw_usd: None,
                margin_used: None,
                maintenance_margin_used: None,
                withdrawable: None,
                below_maintenance: None,
                margin_model: None,
            }),
        )];
        for (ticker, size, entry) in positions {
            rows.push(env(
                at,
                Event::Position(Position {
                    instrument_venue: None,
                    dex: None,
                    ticker: Ticker::new(*ticker).unwrap(),
                    size: n(size),
                    entry_price: Some(n(entry)),
                    mark: None,
                    position_value: None,
                    unrealised_pnl: None,
                    return_on_equity: None,
                    liquidation_price: None,
                    leverage: None,
                    leverage_type: None,
                    max_leverage: None,
                    margin_used: None,
                    funding_all_time: None,
                    funding_since_open: None,
                    funding_since_change: None,
                }),
            ));
        }
        rows
    }

    #[test]
    fn a_position_the_snapshot_holds_and_the_fold_does_not_is_named() {
        let rows = snapshot(10, &[("BTC", "1", "100")], AccountMode::Disabled);
        let f = fold(&rows, &tol());
        assert_eq!(f.snapshot_differences.len(), 1);
        let d = &f.snapshot_differences[0];
        assert_eq!(
            (d.ticker.as_str(), d.folded, d.stated),
            ("BTC", None, Some(n("1")))
        );
    }

    #[test]
    fn a_book_that_agrees_with_its_snapshot_is_counted() {
        let mut rows = vec![fill(1, 1, "1", "100", "0")];
        rows.extend(snapshot(10, &[("BTC", "1", "100")], AccountMode::Disabled));
        let f = fold(&rows, &tol());
        assert!(
            f.snapshot_differences.is_empty(),
            "{:?}",
            f.snapshot_differences
        );
        assert_eq!(f.snapshot_agreements, 2, "position and basis");
    }

    #[test]
    fn a_unified_account_has_no_equity_figure() {
        let f = fold(&snapshot(10, &[], AccountMode::Unified), &tol());
        assert!(
            f.equity_not_held
                .iter()
                .any(|r| r.contains("collateral is spot")),
            "{:?}",
            f.equity_not_held
        );
    }

    #[test]
    fn an_unknown_effect_makes_a_cash_flow_partial() {
        let update = |effect| {
            env(
                1,
                Event::LedgerUpdate(galata_wire::LedgerUpdate {
                    kind: "x".into(),
                    effect,
                    counterparty: None,
                    token: None,
                    amount: None,
                    fee: None,
                    direction: None,
                    fee_token: None,
                }),
            )
        };
        let f = fold(
            &[
                update(Effect::Known(vec![galata_wire::DexEffect {
                    dex: None,
                    usdc: n("100"),
                }])),
                update(Effect::Unknown),
            ],
            &tol(),
        );
        let main = &f.cash[""];
        assert_eq!((main.usdc, main.unknown), (n("100"), 1));
    }

    /// A seeded generator, so a failure names the seed that made it.
    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self, below: u64) -> u64 {
            self.0 = self
                .0
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (self.0 >> 33) % below
        }
    }

    /// Fills, funding and snapshots over time: mostly consistent, sometimes a
    /// wrong `startPosition` (a break) or a snapshot that disagrees.
    fn generated(seed: u64) -> Vec<Envelope> {
        let mut rng = Lcg(seed);
        let mut rows = Vec::new();
        let mut position: i64 = 0;
        let mut id = 0;
        for step in 0..120 {
            let at = 1_000 + step * 10;
            match rng.next(10) {
                0..=4 => {
                    id += 1;
                    let size = rng.next(5) as i64 - 2;
                    let size = if size == 0 { 1 } else { size };
                    let start = if rng.next(20) == 0 {
                        position + 1
                    } else {
                        position
                    };
                    let price = 90 + rng.next(20);
                    rows.push(fill(
                        id,
                        at,
                        &size.to_string(),
                        &price.to_string(),
                        &start.to_string(),
                    ));
                    position += size;
                }
                5 => rows.push(env(
                    at,
                    Event::FundingPayment(galata_wire::FundingPayment {
                        dex: None,
                        ticker: Ticker::new("BTC").unwrap(),
                        usdc: n("-0.1"),
                        size: Some(n(&position.to_string())),
                        rate: Some(n("0.0001")),
                        samples: None,
                    }),
                )),
                _ => {
                    let stated = if rng.next(10) == 0 {
                        position + 1
                    } else {
                        position
                    };
                    let size = stated.to_string();
                    let held: Vec<(&str, &str, &str)> = if stated == 0 {
                        vec![]
                    } else {
                        vec![("BTC", size.as_str(), "100")]
                    };
                    rows.extend(snapshot(at, &held, AccountMode::Disabled));
                }
            }
        }
        rows
    }

    #[test]
    fn a_fold_in_settled_batches_is_the_fold_of_the_whole() {
        // `bound-ledger-memory`, D3: a ledger applies rows as they settle,
        // pass by pass; the report must be the one a single fold of every row
        // would write. Batches are consecutive in fold order and never split
        // one moment's rows, as settling by venue time guarantees.
        for seed in 0..200u64 {
            let rows = generated(seed);
            let whole = fold(&rows, &tol());

            let mut ordered = rows.clone();
            ordered.sort_by_key(fold_order);
            let mut rng = Lcg(seed ^ 0x5eed);
            let mut folder = Folder::new(tol());
            let mut batch: Vec<Envelope> = Vec::new();
            for (i, row) in ordered.iter().enumerate() {
                batch.push(row.clone());
                let moment_ends = ordered
                    .get(i + 1)
                    .is_none_or(|next| next.at_micros != row.at_micros);
                if moment_ends && rng.next(4) == 0 {
                    // Handed over in receipt order, not fold order: `apply`
                    // orders its batch itself.
                    batch.reverse();
                    folder.apply(&batch);
                    batch.clear();
                }
            }
            folder.apply(&batch);
            assert_eq!(folder.report(), whole, "seed {seed}");
            // And a report taken mid-way changes nothing.
            let _ = folder.report();
            assert_eq!(folder.report(), whole, "seed {seed}, reported twice");
        }
    }
}
