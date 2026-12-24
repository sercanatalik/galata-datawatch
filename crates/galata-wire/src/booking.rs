//! **What happened on an account, in one form for every venue**
//! (`add-normalized-trade-model`).
//!
//! A [`Booking`] is one dated fact: a fill, a funding payment, a fee, an
//! option's settlement, a transfer, an opening balance, or a correction of an
//! earlier one. Positions, P&L and risk read bookings and never a venue's own
//! conventions, so nothing here is spelled as a venue spells it except names
//! and identifiers. An event that cannot be stated this way is not a booking.
//!
//! # Signs
//!
//! - **A quantity** is the change in what the account holds: positive bought,
//!   negative sold.
//! - **An amount** ([`Money`]) is cash as the account sees it: positive
//!   received, negative paid.
//! - **A fee is a cost**, the one exception: positive charged, negative a
//!   rebate.
//!
//! # Unknown is absent
//!
//! A price, a fee or an entry the venue did not state is `None`, never zero.
//!
//! # Identity
//!
//! [`Booking::id`] is read from the booking itself, so an identity cannot
//! disagree with what it names, and one event converted twice has one id.
//!
//! ```
//! use galata_wire::booking::{Booking, Detail, Fill, FillContext, InstrumentId, Money};
//! use galata_wire::{Account, Num, Venue};
//!
//! let fill = Booking {
//!     venue: Venue::new("hyperliquid")?,
//!     account: Account::new("example")?,
//!     epoch: None,
//!     at_micros: 1_758_326_400_000_000,
//!     recv_micros: 1_758_326_400_012_000,
//!     detail: Detail::Fill(Fill {
//!         instrument: InstrumentId::new(Venue::new("hyperliquid")?, None, "BTC"),
//!         quantity: Num::from(-2), // sold two
//!         price: Some(Num::from(90_000)),
//!         fee: Some(Money::new(Num::from(18), "USDC")), // a cost
//!         order_id: "7".into(),
//!         trade_id: "11".into(),
//!         forced: false,
//!         context: FillContext::default(),
//!     }),
//! };
//! assert_eq!(fill.id(), fill.clone().id());
//! # Ok::<(), galata_wire::TokenError>(())
//! ```

use serde::{Deserialize, Serialize};

use crate::execution::Product;
use crate::{Account, Num, Venue};

/// An instrument, named: where it is listed and what the venue calls it.
///
/// **Its name says nothing about it.** What it is comes from its [`Terms`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct InstrumentId {
    /// Where it trades. A paper account's instruments name the venue they are
    /// listed on, not `paper`.
    pub venue: Venue,
    /// The dex, where the venue has several. `None` is the main or only one.
    pub dex: Option<String>,
    /// The market, as the venue names it. Text, because a spot pair
    /// (`PURR/USDC`, `@107`) is no [`Ticker`](crate::Ticker).
    pub market: String,
}

impl InstrumentId {
    /// Name an instrument.
    pub fn new(venue: Venue, dex: Option<String>, market: impl Into<String>) -> InstrumentId {
        InstrumentId {
            venue,
            dex,
            market: market.into(),
        }
    }
}

/// A net booked position with the reference used to measure it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskPosition {
    /// Reference data for this position.
    pub terms: Terms,
    /// Signed number of contracts before applying the multiplier.
    pub quantity: Num,
}

/// What an instrument is, from reference data and never from its name.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Terms {
    /// Which instrument.
    pub instrument: InstrumentId,
    /// What kind of contract it is, with an option's own terms.
    pub contract: Contract,
    /// What its price follows: `BTC` for a perpetual, an option or a spot
    /// holding of it.
    pub underlying: String,
    /// The currency its price is stated in.
    pub quote: String,
    /// The currency its cash moves in.
    pub settlement: String,
    /// Units of the underlying in one unit of quantity.
    pub multiplier: Num,
}

/// The kinds of contract a booking can be on. An option carries its terms, so
/// one without a strike or an expiry cannot be written down.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Contract {
    /// The asset itself.
    Spot,
    /// A perpetual future.
    Perpetual,
    /// A European option.
    Option(OptionTerms),
}

impl Contract {
    /// The product, in the vocabulary orders are placed with.
    pub fn product(&self) -> Product {
        match self {
            Contract::Spot => Product::Spot,
            Contract::Perpetual => Product::Perpetual,
            Contract::Option(_) => Product::Option,
        }
    }
}

/// An option's terms, as the venue stated them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OptionTerms {
    /// The strike, in the quote currency.
    pub strike: Num,
    /// A call or a put.
    pub right: Right,
    /// The moment it expires. The hour is the venue's and differs by
    /// underlying, so it is never read from the date in a name.
    pub expiry_micros: i64,
}

/// Which way an option pays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Right {
    /// Pays above its strike.
    Call,
    /// Pays below its strike.
    Put,
}

/// An amount and the currency it is in.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Money {
    /// How much, exact.
    pub amount: Num,
    /// In what.
    pub currency: String,
}

impl Money {
    /// An amount in a currency.
    pub fn new(amount: Num, currency: impl Into<String>) -> Money {
        Money {
            amount,
            currency: currency.into(),
        }
    }
}

/// One dated fact on one account.
///
/// **No strategy is named here.** Who owns an order is an [`Attribution`],
/// which can change while what the venue reported does not.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Booking {
    /// The account's venue; `paper` for a simulated one.
    pub venue: Venue,
    /// The account, by its alias. Never its address.
    pub account: Account,
    /// A paper account's epoch, so a reset starts a history of its own.
    /// `None` for a real account.
    #[serde(default)]
    pub epoch: Option<u32>,
    /// When it happened, by the venue's clock.
    pub at_micros: i64,
    /// When it was received.
    pub recv_micros: i64,
    /// What happened.
    pub detail: Detail,
}

impl Booking {
    /// This booking's identity.
    pub fn id(&self) -> BookingId {
        BookingId {
            venue: self.venue.clone(),
            account: self.account.clone(),
            epoch: self.epoch,
            key: self.detail.key(self.at_micros),
        }
    }

    /// **A correction of this booking**: `revised` in its place, or nothing
    /// where the venue withdrew it. This booking is not changed.
    ///
    /// `revision` counts the corrections of one booking from 1; the highest
    /// stands. Refused where this is itself a correction, or where `revised`
    /// is a different event.
    pub fn corrected(
        &self,
        revision: u32,
        revised: Option<Detail>,
        at_micros: i64,
        recv_micros: i64,
    ) -> Result<Booking, CorrectionError> {
        if matches!(self.detail, Detail::Correction(_)) {
            return Err(CorrectionError::OfACorrection);
        }
        let replaces = self.detail.key(self.at_micros);
        if revised
            .as_ref()
            .is_some_and(|r| r.key(self.at_micros) != replaces)
        {
            return Err(CorrectionError::AnotherEvent);
        }
        Ok(Booking {
            at_micros,
            recv_micros,
            detail: Detail::Correction(Correction {
                replaces,
                revision,
                revised: revised.map(Box::new),
            }),
            ..self.clone()
        })
    }
}

/// Why a correction was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum CorrectionError {
    /// Corrections are of the original, by revision, never of each other.
    #[error("a correction is corrected by a later revision of the original booking")]
    OfACorrection,
    /// The replacement names a different event.
    #[error("the revised booking is a different event from the one it replaces")]
    AnotherEvent,
}

/// What a booking says happened.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Detail {
    /// The account traded.
    Fill(Fill),
    /// A perpetual position paid or received funding.
    Funding(Funding),
    /// A fee charged on its own, not on a fill.
    Fee(Fee),
    /// An option reached its expiry and was settled.
    Settlement(Settlement),
    /// Something moved into or out of the account.
    Transfer(Transfer),
    /// What the account already held when its record begins.
    OpeningBalance(OpeningBalance),
    /// An earlier booking restated.
    Correction(Correction),
}

impl Detail {
    fn key(&self, at_micros: i64) -> Key {
        match self {
            Detail::Fill(f) => Key::Fill {
                trade_id: f.trade_id.clone(),
                order_id: f.order_id.clone(),
            },
            Detail::Funding(f) => Key::Funding {
                instrument: f.instrument.clone(),
                at_micros,
                amount: f.amount.amount,
            },
            Detail::Fee(f) => Key::Fee {
                source_id: f.source_id.clone(),
            },
            Detail::Settlement(s) => Key::Settlement {
                instrument: s.instrument.clone(),
                expiry_micros: s.expiry_micros,
            },
            Detail::Transfer(t) => Key::Transfer {
                source_id: t.source_id.clone(),
            },
            Detail::OpeningBalance(o) => Key::OpeningBalance {
                instrument: o.instrument.clone(),
            },
            Detail::Correction(c) => Key::Correction {
                replaces: Box::new(c.replaces.clone()),
                revision: c.revision,
            },
        }
    }
}

/// A trade of the account's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fill {
    /// What was traded.
    pub instrument: InstrumentId,
    /// Signed: positive bought. As traded: a fee taken in the token bought
    /// leaves less of it, and is in `fee`.
    pub quantity: Num,
    /// What it traded at, in the quote currency.
    pub price: Option<Num>,
    /// What it cost, positive when charged. `None` is not stated, not free.
    pub fee: Option<Money>,
    /// The venue's order id. Attribution follows it.
    pub order_id: String,
    /// The venue's trade id. Both sides of one trade share it.
    pub trade_id: String,
    /// **The venue took it from the whole account, with no order**: a
    /// liquidation stated as a share of everything held. No strategy's order
    /// owns it, so it falls on each holder by signed share.
    #[serde(default)]
    pub forced: bool,
    /// What was known when it traded.
    #[serde(default)]
    pub context: FillContext,
}

/// What was known about a fill when it happened.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct FillContext {
    /// The price it is measured against. `None` where no fresh one was held at
    /// or before the fill.
    pub reference: Option<ReferencePrice>,
    /// What groups the legs of one RFQ or package, where one is known.
    pub package: Option<String>,
}

/// A price held at a moment, and whose it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReferencePrice {
    /// In the instrument's quote currency.
    pub price: Num,
    /// Whose.
    pub source: PriceSource,
    /// As of when.
    pub at_micros: i64,
}

/// Whose price it is.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceSource {
    /// The mark of the venue the instrument is listed on.
    VenueMark,
    /// A calculator's fair value, by the calculator's name.
    Model(String),
}

/// Funding on a perpetual position.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Funding {
    /// The perpetual.
    pub instrument: InstrumentId,
    /// Positive when received.
    pub amount: Money,
}

/// A fee charged on its own, such as a liquidation's.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Fee {
    /// What it was charged on, where that is one instrument.
    pub instrument: Option<InstrumentId>,
    /// What it cost, positive when charged.
    pub cost: Money,
    /// What makes it itself among the account's fees, stable across reads.
    pub source_id: String,
}

/// An option settled at its expiry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Settlement {
    /// The option.
    pub instrument: InstrumentId,
    /// The expiry it settled at.
    pub expiry_micros: i64,
    /// The change that closes the position: negative for a long.
    pub quantity: Num,
    /// The underlying's settlement price, where stated.
    pub settlement_price: Option<Num>,
    /// What it paid, positive when received. Zero for an option that expired
    /// worthless.
    pub cash: Money,
}

/// Something moved into or out of an account, with no trade.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Transfer {
    /// What moved.
    pub moved: Moved,
    /// What makes it itself among the account's transfers, stable across
    /// reads. Never a transaction hash, which resolves to an address.
    pub source_id: String,
}

/// What a transfer moved.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Moved {
    /// Cash or a token, positive into the account.
    Money(Money),
    /// A position, from one account of an owner to another.
    Position {
        /// What was moved.
        instrument: InstrumentId,
        /// The change in what this account holds: positive into it.
        quantity: Num,
        /// The price the venue moved it at. One account leaves at it and the
        /// other enters, so their combined P&L does not change.
        price: Option<Num>,
    },
}

/// A holding older than the account's record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpeningBalance {
    /// What was held.
    pub instrument: InstrumentId,
    /// Signed.
    pub quantity: Num,
    /// Its average entry, where one is known.
    pub entry: Option<Num>,
}

/// An earlier booking of the same account, restated.
///
/// Made by [`Booking::corrected`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Correction {
    /// Which booking.
    pub replaces: Key,
    /// 1 for the first correction of it; the highest stands.
    pub revision: u32,
    /// What it should have said, or `None` where it should not exist.
    pub revised: Option<Box<Detail>>,
}

/// A booking's identity: whose record it is in, and what the venue calls it.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct BookingId {
    /// The account's venue.
    pub venue: Venue,
    /// The account.
    pub account: Account,
    /// A paper account's epoch.
    #[serde(default)]
    pub epoch: Option<u32>,
    /// Which event of the account's.
    pub key: Key,
}

/// What tells one event of an account from another, by kind.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Key {
    /// A trade id alone is shared by a trade's two sides.
    Fill {
        /// The venue's trade id.
        trade_id: String,
        /// The venue's order id.
        order_id: String,
    },
    /// No venue gives a payment an id of its own. **The amount is part of
    /// it**: Derive pays one position twice at one moment, in different
    /// amounts, and its batch is shared by payments too (measured 2026-12-23).
    /// So a payment restated in another amount reads as another payment.
    Funding {
        /// The perpetual.
        instrument: InstrumentId,
        /// When it was paid.
        at_micros: i64,
        /// How much, signed.
        amount: Num,
    },
    /// A fee, by its source.
    Fee {
        /// See [`Fee::source_id`].
        source_id: String,
    },
    /// An option settles once.
    Settlement {
        /// The option.
        instrument: InstrumentId,
        /// Its expiry.
        expiry_micros: i64,
    },
    /// A transfer, by its source.
    Transfer {
        /// See [`Transfer::source_id`].
        source_id: String,
    },
    /// An instrument has one opening balance.
    OpeningBalance {
        /// What was held.
        instrument: InstrumentId,
    },
    /// One revision of one booking.
    Correction {
        /// The booking corrected.
        replaces: Box<Key>,
        /// Which correction of it.
        revision: u32,
    },
}

/// **Which strategy owns something**, from a moment on.
///
/// Held apart from bookings and kept as a history: a move is another
/// attribution of the same subject, and the newest decides.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Attribution {
    /// The account's venue.
    pub venue: Venue,
    /// The account.
    pub account: Account,
    /// A paper account's epoch.
    #[serde(default)]
    pub epoch: Option<u32>,
    /// What is owned.
    pub subject: Subject,
    /// By which strategy.
    pub strategy: String,
    /// When it was decided.
    pub decided_at_micros: i64,
}

/// What a strategy can own. Funding and settlements have no owner of their
/// own: they follow the positions they fall on.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Subject {
    /// An order, and so every fill of it.
    Order {
        /// The venue's order id.
        order_id: String,
    },
    /// A holding older than the record.
    OpeningBalance {
        /// What was held.
        instrument: InstrumentId,
    },
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fmt::Debug;

    use serde::de::DeserializeOwned;

    use super::*;

    const AT: i64 = 1_798_012_800_000_000;

    fn n(s: &str) -> Num {
        s.parse().unwrap()
    }

    fn venue(name: &str) -> Venue {
        Venue::new(name).unwrap()
    }

    fn option() -> InstrumentId {
        InstrumentId::new(venue("derive-xyz"), None, "BTC-20261225-60000-C")
    }

    fn perpetual() -> InstrumentId {
        InstrumentId::new(venue("hyperliquid"), Some("xyz".into()), "GOLD")
    }

    fn booking(detail: Detail) -> Booking {
        Booking {
            venue: venue("derive-xyz"),
            account: Account::new("example").unwrap(),
            epoch: None,
            at_micros: AT,
            recv_micros: AT + 5,
            detail,
        }
    }

    fn fill(trade_id: &str, order_id: &str) -> Fill {
        Fill {
            instrument: option(),
            quantity: n("-0.5"),
            price: Some(n("451.100000000001")),
            fee: Some(Money::new(n("0.3"), "USDC")),
            order_id: order_id.into(),
            trade_id: trade_id.into(),
            forced: false,
            context: FillContext {
                reference: Some(ReferencePrice {
                    price: n("450"),
                    source: PriceSource::VenueMark,
                    at_micros: AT - 1,
                }),
                package: Some("rfq-1".into()),
            },
        }
    }

    /// One booking of every kind. The match below fails to compile when a
    /// kind is added and not listed here.
    fn every_kind() -> Vec<Booking> {
        let filled = booking(Detail::Fill(fill("t1", "o1")));
        let correction = filled.corrected(1, None, AT + 9, AT + 10).unwrap();
        let all = vec![
            filled,
            booking(Detail::Funding(Funding {
                instrument: perpetual(),
                amount: Money::new(n("-1.25"), "USDC"),
            })),
            booking(Detail::Fee(Fee {
                instrument: None,
                cost: Money::new(n("10"), "USDC"),
                source_id: "auction-1".into(),
            })),
            booking(Detail::Settlement(Settlement {
                instrument: option(),
                expiry_micros: AT,
                quantity: n("0.5"),
                settlement_price: Some(n("47293.27810599011")),
                cash: Money::new(n("0"), "USDC"),
            })),
            booking(Detail::Transfer(Transfer {
                moved: Moved::Money(Money::new(n("1000"), "USDC")),
                source_id: "deposit-1".into(),
            })),
            booking(Detail::Transfer(Transfer {
                moved: Moved::Position {
                    instrument: option(),
                    quantity: n("-2"),
                    price: Some(n("310.5")),
                },
                source_id: "move-1".into(),
            })),
            booking(Detail::OpeningBalance(OpeningBalance {
                instrument: perpetual(),
                quantity: n("3"),
                entry: None,
            })),
            correction,
        ];
        let mut seen = [false; 7];
        for b in &all {
            seen[match b.detail {
                Detail::Fill(_) => 0,
                Detail::Funding(_) => 1,
                Detail::Fee(_) => 2,
                Detail::Settlement(_) => 3,
                Detail::Transfer(_) => 4,
                Detail::OpeningBalance(_) => 5,
                Detail::Correction(_) => 6,
            }] = true;
        }
        assert_eq!(seen, [true; 7], "a kind has no example");
        all
    }

    fn round_trips<T: Serialize + DeserializeOwned + PartialEq + Debug>(value: &T) {
        let text = serde_json::to_string(value).unwrap();
        assert_eq!(&serde_json::from_str::<T>(&text).unwrap(), value, "{text}");
    }

    #[test]
    fn every_kind_of_booking_and_its_id_survive_json() {
        for b in every_kind() {
            round_trips(&b);
            round_trips(&b.id());
        }
    }

    #[test]
    fn terms_and_attributions_survive_json() {
        for contract in [
            Contract::Spot,
            Contract::Perpetual,
            Contract::Option(OptionTerms {
                strike: n("60000"),
                right: Right::Call,
                expiry_micros: AT,
            }),
        ] {
            round_trips(&Terms {
                instrument: option(),
                contract,
                underlying: "BTC".into(),
                quote: "USDC".into(),
                settlement: "USDC".into(),
                multiplier: n("1"),
            });
        }
        for subject in [
            Subject::Order {
                order_id: "o1".into(),
            },
            Subject::OpeningBalance {
                instrument: perpetual(),
            },
        ] {
            round_trips(&Attribution {
                venue: venue("hyperliquid"),
                account: Account::new("example").unwrap(),
                epoch: None,
                subject,
                strategy: "carry".into(),
                decided_at_micros: AT,
            });
        }
        round_trips(&PriceSource::Model("helixio".into()));
    }

    #[test]
    fn amounts_are_exact_text_and_an_unstated_fee_is_not_zero() {
        let mut f = fill("t1", "o1");
        f.fee = None;
        let json = serde_json::to_value(booking(Detail::Fill(f))).unwrap();
        assert_eq!(json["detail"]["fill"]["price"], "451.100000000001");
        assert!(json["detail"]["fill"]["fee"].is_null());
    }

    #[test]
    fn a_fill_received_twice_is_one_booking() {
        let first = booking(Detail::Fill(fill("t1", "o1")));
        let mut again = first.clone();
        again.recv_micros += 60_000_000;
        let held: BTreeMap<BookingId, Booking> =
            [first, again].into_iter().map(|b| (b.id(), b)).collect();
        assert_eq!(held.len(), 1);
    }

    #[test]
    fn the_two_sides_of_one_trade_are_two_bookings() {
        let bought = booking(Detail::Fill(fill("t1", "o1")));
        let sold = booking(Detail::Fill(fill("t1", "o2")));
        assert_ne!(bought.id(), sold.id());
    }

    #[test]
    fn a_reset_paper_account_starts_a_history_of_its_own() {
        // The engine's ids may repeat after a reset; the epoch may not.
        let mut before = booking(Detail::Fill(fill("t1", "o1")));
        before.venue = venue("paper");
        before.epoch = Some(1);
        let mut after = before.clone();
        after.epoch = Some(2);
        assert_ne!(before.id(), after.id());
    }

    #[test]
    fn accounts_kinds_and_dexes_do_not_share_an_id() {
        let ids: std::collections::BTreeSet<BookingId> =
            every_kind().iter().map(Booking::id).collect();
        assert_eq!(ids.len(), every_kind().len());

        let mut other = booking(Detail::Fill(fill("t1", "o1")));
        let id = other.id();
        other.account = Account::new("other").unwrap();
        assert_ne!(other.id(), id);

        let funding = |dex: Option<&str>| {
            booking(Detail::Funding(Funding {
                instrument: InstrumentId::new(
                    venue("hyperliquid"),
                    dex.map(str::to_string),
                    "GOLD",
                ),
                amount: Money::new(n("1"), "USDC"),
            }))
            .id()
        };
        assert_ne!(funding(None), funding(Some("xyz")));
    }

    #[test]
    fn two_payments_at_one_moment_are_two_bookings_and_one_read_twice_is_one() {
        let paid = |amount: &str| {
            booking(Detail::Funding(Funding {
                instrument: perpetual(),
                amount: Money::new(n(amount), "USDC"),
            }))
            .id()
        };
        assert_ne!(paid("1.25"), paid("1.5"));
        assert_eq!(paid("1.25"), paid("1.250"));
    }

    #[test]
    fn a_correction_names_its_original_and_leaves_it_as_it_was() {
        let original = booking(Detail::Fill(fill("t1", "o1")));
        let kept = original.clone();
        let mut revised = fill("t1", "o1");
        revised.fee = Some(Money::new(n("0.2"), "USDC"));
        let first = original
            .corrected(1, Some(Detail::Fill(revised.clone())), AT + 1, AT + 2)
            .unwrap();
        let second = original
            .corrected(2, Some(Detail::Fill(revised)), AT + 3, AT + 4)
            .unwrap();
        let Detail::Correction(c) = &first.detail else {
            panic!("a correction");
        };
        assert_eq!(c.replaces, original.id().key);
        assert_eq!(original, kept);
        assert_ne!(first.id(), original.id());
        assert_ne!(first.id(), second.id());
    }

    #[test]
    fn a_correction_of_another_event_or_of_a_correction_is_refused() {
        let original = booking(Detail::Fill(fill("t1", "o1")));
        let other = Some(Detail::Fill(fill("t2", "o1")));
        assert_eq!(
            original.corrected(1, other, AT, AT),
            Err(CorrectionError::AnotherEvent)
        );
        let correction = original.corrected(1, None, AT, AT).unwrap();
        assert_eq!(
            correction.corrected(2, None, AT, AT),
            Err(CorrectionError::OfACorrection)
        );
    }

    #[test]
    fn a_contract_names_its_product() {
        assert_eq!(Contract::Spot.product(), Product::Spot);
        assert_eq!(Contract::Perpetual.product(), Product::Perpetual);
    }
}
