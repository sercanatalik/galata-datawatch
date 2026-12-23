//! **The same account from bookings** (`add-normalized-trade-model`, group 7):
//! its positions and P&L by galata-book's one rule, beside today's fold, and
//! in its place on an account `[markets] bookings` names.
//!
//! ```text
//!   GET /v1/strategies/{venue}/{alias}/bookings    both, and where they differ
//! ```
//!
//! **An account that does not convert whole keeps today's figures**, whatever
//! the setting says: the comparison names each event that was not converted.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path as FsPath;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use galata_book::bookings::{
    self, Converted, Converters, Dollars, Holding, Marks, Openings, Owners, Reference, books_from,
    convert, standing,
};
use galata_datawatch::tape::{ReadError, Window};
use galata_wire::booking::{Attribution, Booking, Contract, Detail, InstrumentId, Moved, Subject};
use galata_wire::snapshot::Held;
use galata_wire::{Account as Alias, Envelope, Ticker, Venue};

use super::*;
use crate::rows::rows_json;

const HYPERLIQUID: &str = "hyperliquid";
const DAY: i64 = 86_400_000_000;

/// How long reference data is kept before what is new is read.
const REFERENCE_FOR: Duration = Duration::from_secs(600);

/// **Whether an account on bookings is still answered from what was read**,
/// where nothing on its subjects has changed. A restated fill and reference
/// data are announced on none of them, so a complete answer lasts as long as
/// reference data does, and one kept on today's fold is soon tried again: the
/// listings may only have arrived after it.
pub(super) fn lasts(on_bookings: bool, age: Duration) -> bool {
    let limit = if on_bookings {
        REFERENCE_FOR
    } else {
        Duration::from_secs(30)
    };
    age < limit
}

/// The instrument a cost on no instrument is shown under.
pub const ACCOUNT_COSTS: &str = "account";

/// Parts nearer than this are the same: the two round at different steps.
const SAME: Num = Num::from_parts(1, 0, 0, false, 6);

/// What instruments are, kept between requests.
#[derive(Debug, Clone, Default)]
pub struct References(Arc<Mutex<Option<ReadAt>>>);

/// Reference data and when it was read.
type ReadAt = (Instant, Arc<Known>);

/// Reference data, and each spot pair's base token.
#[derive(Debug, Clone, Default)]
struct Known {
    /// Every instrument the tape ever stated, by its newest row.
    instruments: BTreeMap<(String, String), galata_wire::Instrument>,
    /// The newest day read.
    day: Option<i64>,
    reference: Reference,
    bases: BTreeMap<String, String>,
}

/// **Every instrument the tape has stated**, those expired long ago as well:
/// an account traded them. A day at a time, from the last one read.
fn read_instruments(root: &FsPath, known: &mut Known) -> Result<(), String> {
    let folder = root.join(format!("kind={}", Kind::Instruments.as_str()));
    if !folder.is_dir() {
        return Ok(());
    }
    let reader = match crate::tape::open(root, &["kind=instruments"]) {
        Ok(reader) => reader,
        Err(ReadError::NoFrontier { .. }) => return Ok(()),
        Err(e) => return Err(e.to_string()),
    };
    for day in crate::metadata::days(root, Kind::Instruments) {
        if known.day.is_some_and(|read| day < read) {
            continue;
        }
        let window = Window {
            kind: Kind::Instruments,
            from_micros: day,
            to_micros: day + DAY,
            ticker: None,
        };
        for batch in &reader.view(window).map_err(|e| e.to_string())? {
            let rows = crate::metadata::reference_rows(batch).map_err(|e| e.to_string())?;
            for (venue, ticker, stated) in rows {
                let key = (venue, ticker);
                let held = known.instruments.get(&key);
                if held.is_none_or(|h| h.observed_at <= stated.observed_at) {
                    known.instruments.insert(key, stated);
                }
            }
        }
        known.day = Some(day);
    }
    Ok(())
}

async fn known(markets: &Shared) -> Result<Arc<Known>, String> {
    let held = markets.references.0.lock().ok().and_then(|h| h.clone());
    let mut known = match held {
        Some((read, known)) if read.elapsed() < REFERENCE_FOR => return Ok(known),
        Some((_, known)) => (*known).clone(),
        None => Known::default(),
    };
    let root = markets.tape.clone();
    let mut known = tokio::task::spawn_blocking(move || {
        read_instruments(&root, &mut known)?;
        Ok::<_, String>(known)
    })
    .await
    .map_err(|e| e.to_string())??;
    let mut reference = Reference::default();
    for ((venue, ticker), stated) in &known.instruments {
        let (Ok(venue), Ok(name)) = (Venue::new(venue), Ticker::new(ticker)) else {
            continue;
        };
        let at = stated.observed_at;
        let event = Event::Instrument(stated.clone());
        reference.instrument(&Envelope::new(venue, name, None, at, event));
    }
    for listing in markets.listings.of(HYPERLIQUID).values() {
        reference.listing(listing);
    }
    let mut listed = false;
    if let Some(spot) = markets.listings.spot_of(HYPERLIQUID) {
        reference.spot_pairs(&spot, &markets.assets);
        let bases = spot.pairs.into_iter().map(|p| (p.name, p.base));
        known.bases = bases.collect();
        listed = true;
    }
    known.reference = reference;
    let known = Arc::new(known);
    // Not kept until the listings are heard: they arrive after the start.
    if listed && let Ok(mut held) = markets.references.0.lock() {
        *held = Some((Instant::now(), known.clone()));
    }
    Ok(known)
}

/// The kinds a booking is made of beside the fills and funding already read.
const MORE: [Kind; 4] = [
    Kind::FillRevisions,
    Kind::LedgerUpdates,
    Kind::Liquidations,
    Kind::OptionSettlements,
];

/// **An account's rows as the events they were projected from.**
fn events(venue: &Venue, alias: &Alias, kind: Kind, rows: &[Row]) -> Result<Vec<Envelope>, String> {
    let of = |row: &Row, body: Value| -> Result<Envelope, String> {
        let int = |name: &str| row.get(name).and_then(Value::as_i64);
        let event = serde_json::from_value(body)
            .map_err(|e| format!("a row of {} was not read: {e}", kind.as_str()))?;
        let recv = int("recv_micros").unwrap_or_default();
        let at = int("at_micros");
        Ok(Envelope::for_account(
            venue.clone(),
            alias.clone(),
            at,
            recv,
            event,
        ))
    };
    let field = |row: &Row, name: &str| row.get(name).cloned().unwrap_or(Value::Null);
    if kind == Kind::Liquidations {
        // One row a balance: a part is every row that shares its id.
        let mut parts: BTreeMap<(String, String), (Row, Value)> = BTreeMap::new();
        for row in rows {
            let key = (
                text(row, "phase").unwrap_or_default().to_string(),
                text(row, "id").unwrap_or_default().to_string(),
            );
            let (_, body) = parts.entry(key).or_insert_with(|| {
                let ids = text(row, "trade_ids").unwrap_or_default();
                let ids: Vec<&str> = ids.split(',').filter(|id| !id.is_empty()).collect();
                let body = json!({
                    "phase": field(row, "phase"), "id": field(row, "id"),
                    "cash": field(row, "cash"), "fee": field(row, "fee"),
                    "positions": [], "collateral": [], "trade_ids": ids,
                });
                (row.clone(), body)
            });
            let list = match text(row, "entry") {
                Some("position") => "positions",
                Some("collateral") => "collateral",
                _ => continue,
            };
            if let Some(list) = body[list].as_array_mut() {
                list.push(json!({
                    "dex": field(row, "dex"), "market": field(row, "ticker"),
                    "amount": field(row, "amount"),
                }));
            }
        }
        let parts = parts.into_values();
        return parts
            .map(|(row, body)| of(&row, json!({ "Liquidation": body })))
            .collect();
    }
    rows.iter()
        .map(|row| {
            let mut body = serde_json::Map::new();
            let mut take = |names: &[&str]| {
                for name in names {
                    body.insert((*name).to_string(), field(row, name));
                }
            };
            let name = match kind {
                Kind::Fills | Kind::FillRevisions => {
                    take(&[
                        "instrument_venue",
                        "dex",
                        "side",
                        "price",
                        "size",
                        "fee",
                        "fee_token",
                        "direction",
                        "order_id",
                        "trade_id",
                        "fill_model",
                        "package",
                        "is_transfer",
                    ]);
                    // A spot fill renamed to its token keeps its pair here.
                    let market = text(row, "market").or_else(|| text(row, "ticker"));
                    body.insert("market".into(), json!(market));
                    if kind == Kind::Fills {
                        "Fill"
                    } else {
                        "FillRevision"
                    }
                }
                Kind::FundingPayments => {
                    take(&["dex", "ticker", "usdc"]);
                    "FundingPayment"
                }
                Kind::LedgerUpdates => {
                    take(&["token", "amount", "fee", "fee_token", "direction"]);
                    body.insert("kind".into(), field(row, "update_kind"));
                    body.insert("effect".into(), json!({ "known": [] }));
                    if let Some(other) = text(row, "counterparty") {
                        let kind = text(row, "counterparty_kind").unwrap_or("fingerprint");
                        body.insert("counterparty".into(), json!({ kind: other }));
                    }
                    "LedgerUpdate"
                }
                Kind::OptionSettlements => {
                    take(&["expiry_micros", "amount", "settlement_price", "value"]);
                    take(&["realised_pnl"]);
                    body.insert("instrument".into(), field(row, "ticker"));
                    "OptionSettlement"
                }
                other => return Err(format!("{} is not booked", other.as_str())),
            };
            of(row, json!({ name: body }))
        })
        .collect()
}

/// The venue marks each liquidation that states no fills is booked at.
fn taking_marks(root: &FsPath, events: &[Envelope], reference: &Reference) -> Marks {
    let mut marks = Vec::new();
    for e in events {
        let (Event::Liquidation(l), Some(at), Some(venue)) = (&e.event, e.at_micros, e.venue())
        else {
            continue;
        };
        if !l.trade_ids.is_empty() || l.positions.is_empty() {
            continue;
        }
        let Ok(reader) = crate::tape::open(root, &["kind=marks"]) else {
            continue;
        };
        for p in &l.positions {
            let window = Window {
                kind: Kind::Marks,
                from_micros: at - 2 * bookings::FRESH_MICROS,
                to_micros: at + 1,
                ticker: Some(p.market.clone()),
            };
            let rows = reader.view(window).unwrap_or_default();
            for row in rows.iter().flat_map(rows_json) {
                let int = |name: &str| row.get(name).and_then(Value::as_i64);
                let mark = json!({ "Mark": { "mark": row.get("mark") } });
                if text(&row, "venue") == Some(venue.as_str())
                    && let (Ok(ticker), Ok(mark)) =
                        (Ticker::new(&p.market), serde_json::from_value(mark))
                {
                    let recv = int("recv_micros").unwrap_or_default();
                    let at = int("at_micros");
                    marks.push(Envelope::new(venue.clone(), ticker, at, recv, mark));
                }
            }
        }
    }
    Marks::of(&marks, reference)
}

/// Every currency that is no dollar, and when it was paid or priced in.
fn currencies(bookings: &[Booking], reference: &Reference) -> BTreeSet<(String, i64)> {
    let mut out = BTreeSet::new();
    for (b, detail) in standing(bookings) {
        let mut of = |currency: &str| {
            out.insert((currency.to_string(), b.at_micros));
        };
        let quoted = |id: &InstrumentId| reference.of(id).map(|t| t.quote).unwrap_or_default();
        match detail {
            Detail::Fill(f) => {
                of(&quoted(&f.instrument));
                if let Some(fee) = &f.fee {
                    of(&fee.currency);
                }
            }
            Detail::Funding(f) => of(&f.amount.currency),
            Detail::Fee(f) => of(&f.cost.currency),
            Detail::Settlement(s) => of(&s.cash.currency),
            Detail::OpeningBalance(o) => of(&quoted(&o.instrument)),
            Detail::Transfer(t) => match &t.moved {
                Moved::Money(m) => of(&m.currency),
                Moved::Position { instrument, .. } => of(&quoted(instrument)),
            },
            Detail::Correction(_) => {}
        }
    }
    out
}

/// **One account's record as bookings**, with what valuing them needs.
#[derive(Debug, Clone)]
pub(super) struct Booked {
    paper: bool,
    known: Arc<Known>,
    assets: Assets,
    converted: Converted,
    openings: Openings,
    /// The opening balances, then every booking.
    bookings: Vec<Booking>,
    rates: BTreeMap<(String, i64), Num>,
    /// Holdings now that were not named, so have no opening.
    unnamed: BTreeSet<String>,
}

/// The rows of an account's history a [`Booked`] is made of.
pub(super) async fn of(markets: &Shared, f: &Folded, alias: &str) -> Result<Booked, String> {
    let refused = |r: Refused| r.to_string();
    let known = known(markets).await?;
    let (venue, account) = (
        Venue::new(f.venue.as_str()).map_err(|e| e.to_string())?,
        Alias::new(alias).map_err(|e| e.to_string())?,
    );
    let own: Vec<Row> = f
        .fills
        .iter()
        .filter(|r| !text(r, "order_id").is_some_and(|id| id.starts_with(OPENING_ORDER)))
        .cloned()
        .collect();
    let mut all = events(&venue, &account, Kind::Fills, &own)?;
    all.extend(events(&venue, &account, Kind::FundingPayments, &f.funding)?);
    for kind in MORE {
        if accounts::kinds_of(&f.venue).contains(&kind) {
            let rows = accounts::rows_between(markets, &f.venue, alias, kind, (f.from, f.to));
            let rows = rows.await.map_err(refused)?.rows;
            all.extend(events(&venue, &account, kind, &rows)?);
        }
    }
    let root = markets.tape.clone();
    let assets = markets.assets.clone();
    let paper = f.venue == PAPER;
    let (known_there, table) = (known.clone(), assets.clone());
    let held = if paper {
        (Vec::new(), BTreeSet::new())
    } else {
        holdings_now(markets, f, alias, &known).await?
    };
    let (start, unnamed) = (f.from, held.1);
    let holdings = held.0;
    let made = move || {
        let reference = &known_there.reference;
        let marks = taking_marks(&root, &all, reference);
        let converted = convert(&all, reference, &marks, &Converters::default());
        let openings = if paper {
            Openings::default()
        } else {
            let whose = (&venue, &account);
            bookings::openings(whose, &holdings, &converted, reference, &table, start)
        };
        let opened = openings.bookings.iter().chain(&converted.bookings);
        let bookings: Vec<Booking> = opened.cloned().collect();
        let mut rates = BTreeMap::new();
        for (currency, at) in currencies(&bookings, reference) {
            if let AssetKind::Factor(asset) = table.kind(&currency)
                && let Some(price) = tape_price(&root, HYPERLIQUID, &asset, at)
            {
                rates.insert((asset, at), price);
            }
        }
        (converted, openings, bookings, rates)
    };
    let (converted, openings, bookings, rates) = tokio::task::spawn_blocking(made)
        .await
        .map_err(|e| e.to_string())?;
    Ok(Booked {
        paper,
        known,
        assets,
        converted,
        openings,
        bookings,
        rates,
        unnamed,
    })
}

/// What a real account holds now, by instrument, with the entries its history
/// first states; and what it holds that no reference data names.
async fn holdings_now(
    markets: &Shared,
    f: &Folded,
    alias: &str,
    known: &Known,
) -> Result<(Vec<Holding>, BTreeSet<String>), String> {
    let now = accounts::now(markets, &f.venue, alias)
        .await
        .map_err(|r| r.to_string())?;
    let entries = entries(markets, &f.venue, alias).await;
    let venue = Venue::new(f.venue.as_str()).map_err(|e| e.to_string())?;
    let (mut held, mut unnamed) = (Vec::new(), BTreeSet::new());
    let mut take = |market: Option<String>, dex: Option<&str>, ticker: String, quantity: Num| {
        let named = market.and_then(|m| known.reference.get(&venue, dex, &m).ok());
        match named {
            Some(terms) => held.push(Holding {
                instrument: terms.instrument,
                quantity,
                entry: entries.get(&ticker).copied(),
            }),
            None => {
                unnamed.insert(ticker);
            }
        }
    };
    let rows = |kind: &str| now["kinds"][kind]["rows"].as_array().cloned();
    for (kind, size) in [("positions", "size"), ("position_state", "amount")] {
        for row in rows(kind).into_iter().flatten() {
            if let (Some(t), Some(n)) = (row["ticker"].as_str(), row_num(&row, size))
                && !n.is_zero()
            {
                take(Some(t.into()), row["dex"].as_str(), t.into(), n);
            }
        }
    }
    for (kind, amount) in [("balances", "total"), ("collateral", "amount")] {
        for row in rows(kind).into_iter().flatten() {
            if let (Some(token), Some(n)) = (row["asset"].as_str(), row_num(&row, amount))
                && matches!(markets.assets.kind(token), AssetKind::Factor(_))
                && !n.is_zero()
            {
                // Any pair of it names the token.
                let pair = known.bases.iter().find(|(_, base)| *base == token);
                let pair = pair.map(|(pair, _)| pair.clone());
                take(pair, None, spot_instrument(token), n);
            }
        }
    }
    Ok((held, unnamed))
}

impl Booked {
    /// Why this account keeps today's figures, where it does: something in
    /// its record is not in its bookings.
    pub(super) fn incomplete(&self) -> Option<String> {
        let (events, unknown) = (
            self.converted.unconverted.len(),
            self.openings.unknown.len(),
        );
        if events == 0 && unknown == 0 && self.unnamed.is_empty() {
            return None;
        }
        let first = self.converted.unconverted.first();
        let first = first.map_or_else(String::new, |u| {
            let market = u.market.as_deref().unwrap_or("no instrument");
            format!(" (first: {} of {market}, {})", u.kind, u.why)
        });
        Some(format!(
            "{events} events not converted{first}, {} holdings whose opening is not known",
            unknown + self.unnamed.len()
        ))
    }

    /// An instrument as today's drill-down names it.
    fn ticker(&self, id: &InstrumentId) -> String {
        let base = (!self.paper && id.venue.as_str() == HYPERLIQUID)
            .then(|| self.known.bases.get(&id.market))
            .flatten();
        base.map_or_else(|| id.market.clone(), |base| spot_instrument(base))
    }

    fn attributions(&self, strategy_of: &dyn Fn(&str) -> String) -> Owners {
        let mut subjects: BTreeMap<(Venue, Alias, Option<u32>, Subject), String> = BTreeMap::new();
        for (b, detail) in standing(&self.bookings) {
            let opening = |id: &InstrumentId| {
                let order = format!("{OPENING_ORDER}{}", self.ticker(id));
                let instrument = id.clone();
                (Subject::OpeningBalance { instrument }, strategy_of(&order))
            };
            let (subject, strategy) = match detail {
                Detail::Fill(f) if !f.forced => {
                    let order_id = f.order_id.clone();
                    (Subject::Order { order_id }, strategy_of(&f.order_id))
                }
                Detail::OpeningBalance(o) => opening(&o.instrument),
                Detail::Transfer(t) => match &t.moved {
                    Moved::Position { instrument, .. } => opening(instrument),
                    Moved::Money(_) => continue,
                },
                _ => continue,
            };
            let key = (b.venue.clone(), b.account.clone(), b.epoch, subject);
            subjects.insert(key, strategy);
        }
        let owned: Vec<Attribution> = subjects
            .into_iter()
            .map(|((venue, account, epoch, subject), strategy)| Attribution {
                venue,
                account,
                epoch,
                subject,
                strategy,
                decided_at_micros: 0,
            })
            .collect();
        Owners::of(&owned)
    }

    /// **The books today's fold keeps, from the bookings**: as
    /// [`fold_until`] states them, by strategy and ticker.
    pub(super) fn run(
        &self,
        strategy_of: &dyn Fn(&str) -> String,
        since: Option<i64>,
        starts: &BTreeMap<String, Start>,
    ) -> (Books, Option<Books>) {
        let rate = |asset: &str, at: i64| self.rates.get(&(asset.to_string(), at)).copied();
        let dollars = Dollars {
            assets: &self.assets,
            rate: &rate,
        };
        let reference = &self.known.reference;
        // Each instrument a start's prices may name.
        let mut named: BTreeMap<String, Held> = BTreeMap::new();
        for (_, detail) in standing(&self.bookings) {
            let id = match detail {
                Detail::Fill(f) => &f.instrument,
                Detail::OpeningBalance(o) => &o.instrument,
                Detail::Transfer(t) => match &t.moved {
                    Moved::Position { instrument, .. } => instrument,
                    Moved::Money(_) => continue,
                },
                _ => continue,
            };
            if let Ok(held) = reference.held(id) {
                named.insert(self.ticker(id), held);
            }
        }
        let starts: Vec<bookings::Start> = starts
            .iter()
            .map(|(strategy, start)| bookings::Start {
                strategy: strategy.clone(),
                at_micros: start.at,
                units: start
                    .marks
                    .iter()
                    .filter_map(|(ticker, mark)| Some((named.get(ticker)?.clone(), *mark)))
                    .collect(),
            })
            .collect();
        let times: Vec<i64> = since.into_iter().chain([i64::MAX]).collect();
        let owners = self.attributions(strategy_of);
        let made = books_from(&self.bookings, &owners, reference, dollars, &starts, &times);
        let mut made = made.iter().map(|b| self.as_today(b));
        let earlier = since.and_then(|_| made.next());
        (made.next().unwrap_or_default(), earlier)
    }

    fn as_today(&self, books: &bookings::Books) -> Books {
        let mut out = Books::new();
        for (key, line) in &books.lines {
            let strategy = key.strategy.clone();
            let strategy = strategy.unwrap_or_else(|| UNATTRIBUTED.to_string());
            let (ticker, leg, venue) = match &key.held {
                None => (ACCOUNT_COSTS.to_string(), None, None),
                Some(Held::Token { venue, asset }) => {
                    let pair = line.instruments.first();
                    let ticker = pair.map_or_else(|| spot_instrument(asset), |id| self.ticker(id));
                    (ticker, Some(Leg::Spot), Some(venue))
                }
                Some(Held::Position(id)) => {
                    let terms = self.known.reference.of(id);
                    let leg = match terms.map(|t| t.contract) {
                        Ok(Contract::Option(_)) => Leg::Options,
                        _ => Leg::Perp,
                    };
                    (self.ticker(id), Some(leg), Some(&id.venue))
                }
            };
            let book = Book {
                leg,
                venue: venue.filter(|_| self.paper).map(|v| v.to_string()),
                ledger: line.ledger.clone(),
            };
            let held = out.entry(strategy).or_default().entry(ticker);
            held.and_modify(|b| together(&mut b.ledger, &book.ledger))
                .or_insert(book);
        }
        out
    }

    /// Why a ticker's figures may differ from today's.
    fn causes(&self) -> BTreeMap<String, BTreeSet<Cause>> {
        let mut out: BTreeMap<String, BTreeSet<Cause>> = BTreeMap::new();
        for b in &self.bookings {
            let detail = match &b.detail {
                Detail::Correction(c) => match (&c.revised, &c.replaces) {
                    (Some(revised), _) => revised.as_ref(),
                    _ => continue,
                },
                detail => detail,
            };
            let restated = matches!(b.detail, Detail::Correction(_)).then_some(Cause::Restated);
            let (ticker, cause) = match detail {
                Detail::Fill(f) => {
                    let cause = if f.forced {
                        Some(Cause::Liquidation)
                    } else {
                        f.fee.is_none().then_some(Cause::FeeNotStated)
                    };
                    (self.ticker(&f.instrument), cause)
                }
                Detail::Settlement(s) => {
                    let cause = (!self.paper).then_some(Cause::Settlement);
                    (self.ticker(&s.instrument), cause)
                }
                Detail::Transfer(t) => match &t.moved {
                    Moved::Position { instrument, .. } => {
                        (self.ticker(instrument), Some(Cause::Transfer))
                    }
                    Moved::Money(m) => match self.assets.kind(&m.currency) {
                        AssetKind::Factor(_) => {
                            (spot_instrument(&m.currency), Some(Cause::TokenMoved))
                        }
                        AssetKind::Stablecoin => continue,
                    },
                },
                Detail::Fee(f) => {
                    let id = f.instrument.as_ref();
                    let ticker = id.map_or_else(|| ACCOUNT_COSTS.into(), |id| self.ticker(id));
                    (ticker, Some(Cause::AccountFee))
                }
                _ => continue,
            };
            let causes = restated.into_iter().chain(cause);
            out.entry(ticker).or_default().extend(causes);
        }
        out
    }
}

/// Two lines shown under one ticker: the same name on two dexes.
fn together(a: &mut Ledger, b: &Ledger) {
    if a.size.is_zero() {
        (a.entry, a.entry_unknown) = (b.entry, b.entry_unknown);
    } else if !b.size.is_zero() {
        // Two positions have no one entry.
        (a.entry, a.entry_unknown) = (Num::ZERO, true);
    }
    a.size += b.size;
    a.realised += b.realised;
    a.unknown_closes += b.unknown_closes;
    a.fees += b.fees;
    a.funding += b.funding;
    a.unknown_costs += b.unknown_costs;
}

/// Something a record holds that today's fold and the bookings read apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Cause {
    /// A real option settled: today's fold books nothing.
    Settlement,
    /// A fee not stated is unknown, and is nothing in today's fold.
    FeeNotStated,
    /// A position moved between subaccounts, a trade in today's fold.
    Transfer,
    /// What a liquidation took, with no fill of its own.
    Liquidation,
    /// A token moved in or out: in the opening holding in today's fold.
    TokenMoved,
    /// A fee charged on its own, which today's fold does not read.
    AccountFee,
    /// A fill the venue restated: today's fold keeps the first statement.
    Restated,
}

impl Cause {
    /// Whether it is on the design's list of accepted differences.
    fn accepted(self) -> bool {
        matches!(
            self,
            Cause::Settlement | Cause::FeeNotStated | Cause::Transfer
        )
    }
}

/// One part of one position that the two state apart.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
pub struct Differs {
    /// The strategy.
    pub strategy: String,
    /// The instrument.
    pub ticker: String,
    /// `size`, `entry`, `realised`, `fees` or `funding`.
    pub part: &'static str,
    /// Today's; `None` where unknown.
    pub today: Option<Num>,
    /// The bookings'; `None` where unknown.
    pub bookings: Option<Num>,
    /// What may explain it.
    pub causes: BTreeSet<Cause>,
    /// Every cause is an accepted one, and there is one.
    pub accepted: bool,
}

/// The parts of a ledger the two are compared by.
fn parts(l: &Ledger) -> [(&'static str, Option<Num>); 5] {
    let entry = match (l.size.is_zero(), l.entry_unknown) {
        (true, _) => Some(Num::ZERO),
        (false, unknown) => (!unknown).then_some(l.entry),
    };
    let costs = l.unknown_costs == 0;
    [
        ("size", Some(l.size)),
        ("entry", entry),
        ("realised", (l.unknown_closes == 0).then_some(l.realised)),
        ("fees", costs.then_some(l.fees)),
        ("funding", costs.then_some(l.funding)),
    ]
}

/// **Where two sets of books differ**, by strategy, instrument and part.
fn differences(
    today: &Books,
    bookings: &Books,
    causes: &BTreeMap<String, BTreeSet<Cause>>,
) -> Vec<Differs> {
    let keys: BTreeSet<(&String, &String)> = [today, bookings]
        .into_iter()
        .flatten()
        .flat_map(|(strategy, held)| held.keys().map(move |ticker| (strategy, ticker)))
        .collect();
    let none = Ledger::default();
    let mut out = Vec::new();
    for (strategy, ticker) in keys {
        let ledger = |books: &Books| {
            let book = books.get(strategy).and_then(|held| held.get(ticker));
            book.map_or_else(|| none.clone(), |b| b.ledger.clone())
        };
        let (ours, theirs) = (ledger(today), ledger(bookings));
        for ((part, a), (_, b)) in parts(&ours).into_iter().zip(parts(&theirs)) {
            let same = match (a, b) {
                (Some(a), Some(b)) => (a - b).abs() <= SAME,
                (a, b) => a == b,
            };
            if same {
                continue;
            }
            let causes = causes.get(ticker).cloned().unwrap_or_default();
            out.push(Differs {
                strategy: strategy.clone(),
                ticker: ticker.clone(),
                part,
                today: a.map(|n| n.normalize()),
                bookings: b.map(|n| n.normalize()),
                accepted: !causes.is_empty() && causes.iter().all(|c| c.accepted()),
                causes,
            });
        }
    }
    out
}

/// Each part summed over an account; `None` where one of them is unknown.
fn totals(books: &Books) -> BTreeMap<&'static str, Option<Num>> {
    let mut out: BTreeMap<&'static str, Option<Num>> = BTreeMap::new();
    for book in books.values().flat_map(|held| held.values()) {
        for (part, n) in parts(&book.ledger) {
            // Sizes and entries of different instruments do not add.
            if !matches!(part, "size" | "entry") {
                let sum = out.entry(part).or_insert(Some(Num::ZERO));
                *sum = sum.zip(n).map(|(a, b)| (a + b).normalize());
            }
        }
    }
    out
}

/// `GET /v1/strategies/{venue}/{alias}/bookings`: the account's whole history
/// by today's fold and by its bookings, and where the two differ.
pub async fn compare_route(
    State(markets): State<Shared>,
    Extension(Client(ref client)): Extension<Client>,
    Path((venue, alias)): Path<(String, String)>,
    Query(q): Query<ReadQuery>,
) -> Response {
    let answer = async {
        attributed(&markets, client, &venue, &alias)?;
        let f = folded(&markets, &venue, &alias, q.epoch).await?;
        let made = match &f.booked {
            Some(made) => made.clone(),
            None => of(&markets, &f, &alias)
                .await
                .map(Arc::new)
                .map_err(|e| refuse(StatusCode::SERVICE_UNAVAILABLE, e))?,
        };
        let none = BTreeMap::new();
        let strategy_of = |id: &str| f.strategy_of(id);
        let (today, _, _) = fold_until(&f.fills, &f.funding, strategy_of, None, &none);
        let (from_bookings, _) = made.run(&strategy_of, None, &none);
        let differs = differences(&today, &from_bookings, &made.causes());
        let unexplained = differs.iter().filter(|d| !d.accepted).count();
        let mut unconverted: BTreeMap<(String, Option<String>, String), usize> = BTreeMap::new();
        for u in &made.converted.unconverted {
            let key = (u.kind.to_string(), u.market.clone(), u.why.clone());
            *unconverted.entry(key).or_default() += 1;
        }
        let unconverted: Vec<Value> = unconverted
            .into_iter()
            .map(|((kind, market, why), count)| {
                json!({"kind": kind, "market": market, "why": why, "count": count})
            })
            .collect();
        let unknown = made.openings.unknown.iter().map(|id| made.ticker(id));
        let unknown: BTreeSet<String> = unknown.chain(made.unnamed.iter().cloned()).collect();
        Ok::<_, Response>(
            Json(json!({
                "venue": venue,
                "alias": alias,
                "epoch": f.epoch,
                "history_from": f.from,
                "computed_at": crate::now_micros(),
                "position": f.position,
                // What the other routes answer from, and what was asked for.
                "serving": if f.serves_bookings() { "bookings" } else { "today" },
                "switched": markets.on_bookings(&venue, &alias),
                "incomplete": made.incomplete(),
                "bookings": made.converted.bookings.len(),
                "unconverted": unconverted,
                "openings_unknown": unknown,
                "totals": {"today": totals(&today), "bookings": totals(&from_bookings)},
                "differences": differs,
                "unexplained": unexplained,
            }))
            .into_response(),
        )
    };
    match answer.await {
        Ok(r) | Err(r) => r,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn n(s: &str) -> Num {
        s.parse().unwrap()
    }

    fn books(fees: &str) -> Books {
        let mut ledger = Ledger::default();
        ledger.fill(n("2"), n("100"));
        ledger.fees = n(fees);
        let book = Book {
            leg: Some(Leg::Perp),
            venue: None,
            ledger,
        };
        [("trend".to_string(), [("BTC".to_string(), book)].into())].into()
    }

    #[test]
    fn a_seeded_difference_is_reported_by_its_part_and_one_with_no_cause_is_unexplained() {
        let none = BTreeMap::new();
        assert_eq!(differences(&books("1"), &books("1"), &none), []);
        assert_eq!(differences(&books("1"), &books("1.0000001"), &none), []);
        let differs = differences(&books("1"), &books("1.5"), &none);
        assert_eq!(differs.len(), 1);
        assert_eq!((differs[0].part, differs[0].accepted), ("fees", false));
        assert_eq!(differs[0].today, Some(n("1")));
        assert_eq!(differs[0].bookings, Some(n("1.5")));

        let mut unknown = books("1");
        let book = unknown.get_mut("trend").unwrap().get_mut("BTC").unwrap();
        book.ledger.unknown_costs = 1;
        let causes = |c: &[Cause]| [("BTC".to_string(), c.iter().copied().collect())].into();
        let differs = differences(&books("1"), &unknown, &causes(&[Cause::FeeNotStated]));
        assert!(differs.iter().all(|d| d.accepted && d.bookings.is_none()));
        assert_eq!(totals(&unknown)["fees"], None);
        let both = causes(&[Cause::FeeNotStated, Cause::Liquidation]);
        let differs = differences(&books("1"), &unknown, &both);
        assert!(!differs.iter().any(|d| d.accepted), "one is not accepted");
    }

    #[test]
    fn an_account_kept_on_todays_fold_is_soon_tried_again() {
        let secs = Duration::from_secs;
        assert!(lasts(true, secs(599)) && !lasts(true, secs(600)));
        assert!(lasts(false, secs(29)) && !lasts(false, secs(30)));
    }

    #[test]
    fn a_position_only_one_of_them_holds_is_reported() {
        let differs = differences(&books("0"), &Books::new(), &BTreeMap::new());
        let parts: Vec<&str> = differs.iter().map(|d| d.part).collect();
        assert_eq!(parts, ["size", "entry"]);
    }

    /// Every kind an account is booked from, through the projection's own
    /// rows and back: it books the same.
    #[test]
    fn rows_are_the_events_they_were_projected_from() {
        let (venue, alias) = ("derive-xyz", "acct_s1");
        let of = |at: i64, body: Value| {
            let event: Event = serde_json::from_value(body).unwrap();
            let (v, a) = (Venue::new(venue).unwrap(), Alias::new(alias).unwrap());
            Envelope::for_account(v, a, Some(at), at, event)
        };
        let fill = |fee: &str| {
            json!({"market": "BTC-PERP", "side": "bid", "price": "90000", "size": "2",
                   "fee": fee, "fee_token": "USDC", "order_id": "o1", "trade_id": "t1",
                   "package": "rfq", "is_transfer": false})
        };
        let position = |market: &str, amount: &str| json!({"market": market, "amount": amount});
        let events_of = [
            of(1, json!({ "Fill": fill("1") })),
            of(2, json!({ "FillRevision": fill("1.5") })),
            of(
                3,
                json!({"FundingPayment": {"ticker": "BTC-PERP", "usdc": "-4"}}),
            ),
            of(
                4,
                json!({"LedgerUpdate": {"kind": "deposit", "effect": {"known": []},
                "amount": "50", "fee": "0", "direction": "in",
                "counterparty": {"fingerprint": "f"}}}),
            ),
            of(
                5,
                json!({"Liquidation": {"phase": "taken", "id": "l1", "cash": "-70",
                "fee": "1", "positions": [position("BTC-PERP", "-1"), position("ETH-PERP", "3")],
                "collateral": [position("USDC", "-70")], "trade_ids": ["a", "b"]}}),
            ),
            of(
                6,
                json!({"OptionSettlement": {"instrument": "BTC-20261225-90000-C",
                "expiry_micros": 6, "amount": "-1", "settlement_price": "91000",
                "value": "-1000"}}),
            ),
        ];
        let mut kinds: Vec<Kind> = events_of.iter().map(Envelope::kind).collect();
        kinds.dedup();
        assert_eq!(kinds.len(), 6);
        let mut back = Vec::new();
        for kind in kinds {
            let each: Vec<Envelope> = events_of
                .iter()
                .filter(|e| e.kind() == kind)
                .cloned()
                .collect();
            let batch =
                galata_datawatch::ledger::project::batch(kind, venue, alias, &each).unwrap();
            let rows = rows_json(&batch);
            let (v, a) = (Venue::new(venue).unwrap(), Alias::new(alias).unwrap());
            back.extend(events(&v, &a, kind, &rows).unwrap());
        }
        for (was, now) in events_of.iter().zip(&back) {
            assert_eq!(was.at_micros, now.at_micros);
            assert_eq!(was.recv_micros, now.recv_micros);
            let (was, now) = (&was.event, &now.event);
            assert_eq!(json!(was), json!(now));
        }
    }
}
