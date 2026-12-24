//! What each fill is measured against: the venue's mark when it happened.

use std::collections::BTreeMap;

use galata_wire::booking::{Booking, Detail, InstrumentId, PriceSource, ReferencePrice};
use galata_wire::{Address, Envelope, Event, Num};

use super::Reference;

/// How old a mark may be and still be a fill's reference price: 60 seconds.
pub const FRESH_MICROS: i64 = 60_000_000;

/// Venue marks, by instrument and by when each was held.
#[derive(Debug, Clone, Default)]
pub struct Marks(BTreeMap<InstrumentId, Vec<(i64, i64, Num)>>);

impl Marks {
    /// The marks among a tape's events, in any order.
    pub fn of<'a>(events: impl IntoIterator<Item = &'a Envelope>, reference: &Reference) -> Marks {
        let mut marks: BTreeMap<InstrumentId, Vec<(i64, i64, Num)>> = BTreeMap::new();
        for e in events {
            let (Address::Venue { venue, ticker }, Event::Mark(m)) = (&e.address, &e.event) else {
                continue;
            };
            let (Some(price), Some(id)) = (m.mark, reference.by_ticker(venue, ticker)) else {
                continue;
            };
            let as_of = e.at_micros.unwrap_or(e.recv_micros);
            // Held once it was both stated and received.
            marks
                .entry(id.clone())
                .or_default()
                .push((as_of.max(e.recv_micros), as_of, price));
        }
        for held in marks.values_mut() {
            held.sort_unstable();
        }
        Marks(marks)
    }

    /// The newest mark held at `at`, if it was fresh then.
    pub fn at(&self, instrument: &InstrumentId, at: i64) -> Option<ReferencePrice> {
        self.newest(instrument, at)
            .filter(|mark| at - mark.at_micros <= FRESH_MICROS)
    }

    /// The newest mark held at `at`, however old.
    pub fn newest(&self, instrument: &InstrumentId, at: i64) -> Option<ReferencePrice> {
        let held = self.0.get(instrument)?;
        let (_, as_of, price) = held[..held.partition_point(|(from, ..)| *from <= at)]
            .iter()
            .max_by_key(|(from, as_of, _)| (*as_of, *from))?;
        Some(ReferencePrice {
            price: *price,
            source: PriceSource::VenueMark,
            at_micros: *as_of,
        })
    }

    /// Give each fill the mark held when it happened, or none.
    pub(super) fn attach(&self, bookings: &mut [Booking]) {
        for b in bookings {
            // A correction of a fill is dated by the fill it restates.
            let detail = match &mut b.detail {
                Detail::Correction(c) => match c.revised.as_deref_mut() {
                    Some(revised) => revised,
                    None => continue,
                },
                detail => detail,
            };
            if let Detail::Fill(f) = detail {
                f.context.reference = self.at(&f.instrument, b.at_micros);
            }
        }
    }
}
