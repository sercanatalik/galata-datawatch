//! **The one place a venue's conventions are read.** Each converter turns one
//! recorded event into what it says happened, or says why it cannot.

use galata_wire::booking::{
    Contract, Detail, Fee, Fill, FillContext, Funding, InstrumentId, Money, Moved, Settlement,
    Terms, Transfer,
};
use galata_wire::{
    Counterparty, Direction, Envelope, Event, LedgerUpdate, Liquidation, LiquidationPhase, Num,
    Side, Venue,
};

use super::Record;

/// Hyperliquid.
pub const HYPERLIQUID: &str = "hyperliquid";
/// Derive.
pub const DERIVE: &str = "derive-xyz";
/// The paper engine: an account's venue, never an instrument's.
pub const PAPER: &str = "paper";
const RH_CRYPTO: &str = "rh-crypto";
const USDC: &str = "USDC";

/// What one event says happened: nothing, one thing, or a thing and its fee.
/// An error is why it cannot be stated.
pub type Conversion = Result<Vec<Detail>, String>;

/// Terms of a venue that lists spot alone and states no reference data: on
/// Robinhood Crypto a market is the asset itself. Its cash is a paper
/// account's, the only account that holds it.
pub(super) fn spot_only(venue: &Venue, market: &str) -> Option<Terms> {
    (venue.as_str() == RH_CRYPTO).then(|| Terms {
        instrument: InstrumentId::new(venue.clone(), None, market),
        contract: Contract::Spot,
        underlying: market.to_string(),
        quote: "USD".into(),
        settlement: USDC.into(),
        multiplier: Num::ONE,
    })
}

/// What an instrument's cash moves in. Derive quotes in one currency and pays
/// every product in USDC; elsewhere it is the quote.
pub(super) fn settlement_currency(venue: &Venue, quote: &str) -> String {
    if venue.as_str() == DERIVE {
        USDC
    } else {
        quote
    }
    .to_string()
}

fn signed(fill: &galata_wire::Fill) -> Num {
    match fill.side {
        Side::Bid => fill.size,
        Side::Ask => -fill.size,
    }
}

fn traded(terms: Terms, f: &galata_wire::Fill, fee: Option<Money>) -> Detail {
    Detail::Fill(Fill {
        instrument: terms.instrument,
        quantity: signed(f),
        price: Some(f.price),
        fee,
        order_id: f.order_id.clone(),
        trade_id: f.trade_id.clone(),
        forced: false,
        context: FillContext {
            reference: None,
            package: f.package.clone(),
        },
    })
}

/// A fee in the token the fill states, which must be stated where the fee is.
fn stated_fee(f: &galata_wire::Fill) -> Result<Option<Money>, String> {
    match (f.fee, &f.fee_token) {
        (None, _) => Ok(None),
        (Some(fee), Some(token)) => Ok(Some(Money::new(fee, token.as_str()))),
        (Some(_), None) => Err("it states a fee and not its currency".into()),
    }
}

fn funded(terms: Terms, usdc: Num) -> Conversion {
    if terms.contract != Contract::Perpetual {
        return Err("funding on an instrument that is not a perpetual".into());
    }
    Ok(vec![Detail::Funding(Funding {
        instrument: terms.instrument,
        amount: Money::new(usdc, USDC),
    })])
}

/// Money moved in or out, and its fee where this account paid one.
fn moved(at: i64, u: &LedgerUpdate, fee_currency: Option<&str>) -> Conversion {
    let direction = u.direction.ok_or("it does not state which way it moved")?;
    let amount = u.amount.ok_or("it states no amount")?;
    let currency = u.token.as_deref().unwrap_or(USDC);
    // No venue id survives the record, whose hash names an address, so it is
    // told apart by what it says.
    let other = match &u.counterparty {
        Some(Counterparty::Account(a)) => a.as_str(),
        Some(Counterparty::Fingerprint(f)) => f.as_str(),
        None => "",
    };
    let source_id = format!(
        "{}:{at}:{}:{}:{currency}:{other}",
        u.kind,
        direction.as_str(),
        amount.normalize(),
    );
    let sign = match direction {
        Direction::In => Num::ONE,
        Direction::Out => -Num::ONE,
    };
    let mut out = vec![Detail::Transfer(Transfer {
        moved: Moved::Money(Money::new(sign * amount, currency)),
        source_id: source_id.clone(),
    })];
    // Whoever sent it paid its fee.
    if let Some(fee) = u.fee.filter(|f| !f.is_zero())
        && direction == Direction::Out
    {
        let currency = fee_currency.ok_or("it states a fee and not its currency")?;
        out.push(Detail::Fee(Fee {
            instrument: None,
            cost: Money::new(fee, currency),
            source_id,
        }));
    }
    Ok(out)
}

fn liquidated(l: &Liquidation, record: &Record<'_>, at: i64) -> Conversion {
    if l.phase == LiquidationPhase::Opened {
        let fee = l
            .fee
            .ok_or("a liquidation opened, and its fee is not stated")?;
        return Ok(vec![Detail::Fee(Fee {
            instrument: None,
            cost: Money::new(fee, USDC),
            source_id: format!("liquidation:{}", l.id),
        })]);
    }
    if l.trade_ids.is_empty() {
        return taken(l, record, at);
    }
    // Carried out by fills, which are booked as fills.
    match l.trade_ids.iter().find(|id| !record.has_trade(id)) {
        None => Ok(Vec::new()),
        Some(_) => Err("a liquidation names a fill the record does not hold".into()),
    }
}

/// **What a Derive liquidation took**, for one amount of cash and no price a
/// position: each position leaves at the venue's mark then, and what the cash
/// fell short of their value is the liquidation's cost. The total is the cash
/// the venue stated; only its split between positions is an estimate.
///
/// The cash is `cash_received` and the (negative) USDC slice. An option is
/// worth its mark. A perpetual is worth nothing to the taker, its P&L being
/// settled to cash apart: on the one taking that held a perpetual, that alone
/// gives a cost like the others' (`design/measured.md`, 2026-12-23).
fn taken(l: &Liquidation, record: &Record<'_>, at: i64) -> Conversion {
    let mut cash = l.cash.ok_or("a liquidation that states no cash")?;
    for c in &l.collateral {
        if c.market != USDC {
            return Err("a liquidation took collateral that is not USDC".into());
        }
        cash += c.amount;
    }
    if l.positions.is_empty() {
        return Err("a liquidation that names no position it took".into());
    }
    let source_id = format!("liquidation-taken:{}", l.id);
    let mut out = Vec::new();
    let mut given = Num::ZERO;
    for p in &l.positions {
        let terms = record
            .reference
            .get(record.venue, p.dex.as_deref(), &p.market)?;
        let mark = record
            .marks
            .at(&terms.instrument, at)
            .ok_or("a liquidation took a position with no fresh mark held then")?;
        if terms.contract != Contract::Perpetual {
            given -= p.amount * terms.multiplier * mark.price;
        }
        out.push(Detail::Fill(Fill {
            instrument: terms.instrument,
            quantity: p.amount,
            price: Some(mark.price),
            // Its cost is the liquidation's, below.
            fee: Some(Money::new(Num::ZERO, USDC)),
            order_id: source_id.clone(),
            trade_id: format!("{source_id}:{}", p.market),
            forced: true,
            context: FillContext::default(),
        }));
    }
    out.push(Detail::Fee(Fee {
        instrument: None,
        cost: Money::new(given - cash, USDC),
        source_id,
    }));
    Ok(out)
}

/// Hyperliquid's own accounts.
pub fn hyperliquid(record: &Record<'_>, envelope: &Envelope, at: i64) -> Conversion {
    let terms = |dex: &Option<String>, market: &str| {
        record.reference.get(record.venue, dex.as_deref(), market)
    };
    match &envelope.event {
        Event::Fill(f) => Ok(vec![traded(terms(&f.dex, &f.market)?, f, stated_fee(f)?)]),
        Event::FundingPayment(p) => funded(terms(&p.dex, p.ticker.as_str())?, p.usdc),
        Event::LedgerUpdate(u) => match u.kind.as_str() {
            // Between the account's own dexes: nothing left it.
            "accountClassTransfer" => Ok(Vec::new()),
            "send" if u.direction.is_none() && u.counterparty.is_none() => Ok(Vec::new()),
            // The venue names a send's fee token. The other names none.
            "send" | "spotTransfer" => {
                if u.fee.is_none() && u.direction == Some(Direction::Out) {
                    return Err("it was sent, and its fee is not stated".into());
                }
                moved(at, u, u.fee_token.as_deref())
            }
            "deposit" | "withdraw" | "internalTransfer" | "subAccountTransfer" | "vaultDeposit"
            | "vaultCreate" | "vaultWithdraw" => moved(at, u, Some(USDC)),
            other => Err(format!("a ledger update of type {other:?} is not booked")),
        },
        Event::Liquidation(l) => liquidated(l, record, at),
        other => Err(format!("a row of {} is not booked", other.kind())),
    }
}

/// A Derive wallet's subaccounts. Every fee is in USDC, which the venue does
/// not say on the row.
pub fn derive(record: &Record<'_>, envelope: &Envelope, at: i64) -> Conversion {
    let terms = |market: &str| record.reference.get(record.venue, None, market);
    match &envelope.event {
        Event::Fill(f) if f.is_transfer == Some(true) => {
            let source_id = format!("{}:{}", f.trade_id, f.order_id);
            let instrument = terms(&f.market)?.instrument;
            let fee = f
                .fee
                .ok_or("a transferred position, and its fee is not stated")?;
            let mut out = vec![Detail::Transfer(Transfer {
                moved: Moved::Position {
                    instrument: instrument.clone(),
                    quantity: signed(f),
                    price: Some(f.price),
                },
                source_id: source_id.clone(),
            })];
            if !fee.is_zero() {
                out.push(Detail::Fee(Fee {
                    instrument: Some(instrument),
                    cost: Money::new(fee, USDC),
                    source_id,
                }));
            }
            Ok(out)
        }
        Event::Fill(f) => {
            let fee = f.fee.map(|fee| Money::new(fee, USDC));
            Ok(vec![traded(terms(&f.market)?, f, fee)])
        }
        Event::FundingPayment(p) => funded(terms(p.ticker.as_str())?, p.usdc),
        Event::LedgerUpdate(u) => match u.kind.as_str() {
            "deposit" | "withdrawal" | "transfer" => {
                // In another asset, a fee's currency is not known.
                moved(at, u, u.token.is_none().then_some(USDC))
            }
            other => Err(format!("a ledger update of type {other:?} is not booked")),
        },
        Event::Liquidation(l) => liquidated(l, record, at),
        Event::OptionSettlement(s) => {
            let terms = terms(&s.instrument)?;
            if !matches!(terms.contract, Contract::Option(_)) {
                return Err("a settlement of an instrument that is not an option".into());
            }
            Ok(vec![Detail::Settlement(Settlement {
                instrument: terms.instrument,
                expiry_micros: s.expiry_micros,
                // What closes the position it states.
                quantity: -s.amount,
                settlement_price: s.settlement_price,
                cash: Money::new(s.value, terms.settlement),
            })])
        }
        other => Err(format!("a row of {} is not booked", other.kind())),
    }
}

/// The paper engine's accounts, whose instruments are other venues'.
pub fn paper(record: &Record<'_>, envelope: &Envelope, at: i64) -> Conversion {
    match &envelope.event {
        Event::Fill(f) => {
            let venue = f
                .instrument_venue
                .as_deref()
                .ok_or("a paper fill that names no venue for its instrument")?;
            let venue = Venue::new(venue).map_err(|e| e.to_string())?;
            let terms = record.reference.get(&venue, f.dex.as_deref(), &f.market)?;
            let model = f
                .fill_model
                .as_deref()
                .ok_or("a paper fill that does not state how it was filled")?;
            if model != "settlement" {
                return Ok(vec![traded(terms, f, stated_fee(f)?)]);
            }
            let Contract::Option(option) = &terms.contract else {
                return Err("a settlement of an instrument that is not an option".into());
            };
            if f.fee.is_some_and(|fee| !fee.is_zero()) {
                return Err("a paper settlement that states a fee".into());
            }
            let quantity = signed(f);
            Ok(vec![Detail::Settlement(Settlement {
                expiry_micros: option.expiry_micros,
                quantity,
                // The row's price is the option's own value, not the
                // underlying's price.
                settlement_price: None,
                cash: Money::new(-quantity * terms.multiplier * f.price, &terms.settlement),
                instrument: terms.instrument,
            })])
        }
        Event::FundingPayment(p) => funded(
            record.perpetual(p.dex.as_deref(), p.ticker.as_str())?,
            p.usdc,
        ),
        // An epoch opens with the cash it is given.
        Event::LedgerUpdate(u) if u.kind == super::PAPER_EPOCH => {
            let cash = u.amount.ok_or("a paper epoch that states no cash")?;
            Ok(vec![Detail::Transfer(Transfer {
                moved: Moved::Money(Money::new(cash, USDC)),
                source_id: format!("{}:{at}", u.kind),
            })])
        }
        Event::LedgerUpdate(u) => Err(format!(
            "a ledger update of type {:?} is not booked",
            u.kind
        )),
        other => Err(format!("a row of {} is not booked", other.kind())),
    }
}
