//! What the engine knows of one instrument: its terms, its newest quote, mark
//! and index, its funding rate, and whether it may be filled from.

use galata_wire::{Event, Instrument, Num, Quote, Ticker, Venue};

/// The three venues paper trading executes on (`paper-execution`).
pub const HYPERLIQUID: &str = "hyperliquid";
/// See [`HYPERLIQUID`].
pub const DERIVE: &str = "derive-xyz";
/// See [`HYPERLIQUID`].
pub const RH_CRYPTO: &str = "rh-crypto";

/// What an instrument is, which decides how it is filled, margined and valued.
#[derive(Debug, Clone, PartialEq)]
pub enum Product {
    /// A perpetual: margined, funded.
    Perp {
        /// The venue's maximum leverage, or the stated default where it gives
        /// none (design D8).
        max_leverage: Num,
    },
    /// An option: premium paid in cash, a short margined by the simple rule.
    Option {
        /// The strike.
        strike: Num,
        /// When it expires, as the venue stated it.
        expiry_micros: i64,
        /// A call, or a put.
        call: bool,
        /// The underlying, whose index settles it: `BTC`.
        base: String,
    },
    /// Spot: cash-backed, a balance per asset.
    Spot {
        /// The asset bought and sold: the ticker.
        asset: String,
    },
}

/// Why an instrument cannot be paper traded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Unsupported {
    /// Not a product paper trading executes.
    Unsupported(String),
    /// A supported venue, and no reference data for the instrument yet.
    NoReferenceData,
}

impl Unsupported {
    /// The reason an order update carries.
    pub fn reason(&self) -> String {
        match self {
            Unsupported::Unsupported(why) => format!("unsupported: {why}"),
            Unsupported::NoReferenceData => "no_reference_data".into(),
        }
    }
}

/// The leverage a Derive perpetual is margined at when its reference data
/// states none (design D8).
pub const DEFAULT_MAX_LEVERAGE: u32 = 10;

/// The newest of everything the bus said about one instrument.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Market {
    /// Its reference data, where any has arrived.
    pub instrument: Option<Instrument>,
    /// The newest top of book, with its receipt time.
    pub quote: Option<(Quote, i64)>,
    /// How much of the newest quote's bid paper orders have already taken.
    pub bid_used: Num,
    /// How much of the newest quote's ask paper orders have already taken.
    pub ask_used: Num,
    /// The newest mark, with its receipt time.
    pub mark: Option<(Num, i64)>,
    /// The newest index the instrument's mark carried, with its receipt time.
    pub index: Option<(Num, i64)>,
    /// The newest funding rate, per hour.
    pub funding_rate: Option<Num>,
    /// The venue's newest delta, for an option.
    pub delta: Option<Num>,
    /// While set, a gap or an undelivered span ended at this time and no quote
    /// has arrived since: nothing fills (design D6).
    pub unfillable_until: Option<i64>,
    /// When the newest public trade was received: whether the venue's trades
    /// reach the engine at all (design D5). Absent from a checkpoint written
    /// before it.
    #[serde(default)]
    pub last_trade: Option<i64>,
}

impl Market {
    /// Take one market-data event in, received at `recv`. Returns whether the
    /// instrument's price moved, so holders' valuations are due again.
    pub fn take(&mut self, event: &Event, recv: i64) -> bool {
        match event {
            Event::Instrument(instrument) => {
                self.instrument = Some(instrument.clone());
                false
            }
            Event::Quote(quote) => {
                let tidy = |n: Option<Num>| n.map(|n| n.normalize());
                let quote = Quote {
                    bid_px: tidy(quote.bid_px),
                    ask_px: tidy(quote.ask_px),
                    bid_sz: tidy(quote.bid_sz),
                    ask_sz: tidy(quote.ask_sz),
                    bid_spread: quote.bid_spread,
                    ask_spread: quote.ask_spread,
                };
                self.quote = Some((quote, recv));
                self.bid_used = Num::ZERO;
                self.ask_used = Num::ZERO;
                if self.unfillable_until.is_some_and(|until| recv > until) {
                    self.unfillable_until = None;
                }
                true
            }
            Event::Mark(mark) => {
                if let Some(price) = mark.mark {
                    self.mark = Some((price.normalize(), recv));
                }
                if let Some(index) = mark.index {
                    self.index = Some((index.normalize(), recv));
                }
                mark.mark.is_some()
            }
            Event::Funding(funding) => {
                self.funding_rate = Some(funding.rate.normalize());
                false
            }
            Event::OptionPricing(pricing) => {
                if pricing.delta.is_some() {
                    self.delta = pricing.delta;
                }
                false
            }
            Event::Trade(_) => {
                self.last_trade = Some(recv);
                false
            }
            Event::Gap(gap) => {
                let until = self
                    .unfillable_until
                    .map_or(gap.to_micros, |u| u.max(gap.to_micros));
                self.unfillable_until = Some(until);
                false
            }
            _ => false,
        }
    }

    /// What the instrument is, from its venue and reference data.
    pub fn product(&self, venue: &Venue, ticker: &Ticker) -> Result<Product, Unsupported> {
        match venue.as_str() {
            RH_CRYPTO => Ok(Product::Spot {
                asset: ticker.as_str().to_string(),
            }),
            HYPERLIQUID | DERIVE => {
                let instrument = self
                    .instrument
                    .as_ref()
                    .ok_or(Unsupported::NoReferenceData)?;
                match instrument.contract_type.as_str() {
                    "perp" => Ok(Product::Perp {
                        max_leverage: Num::from(
                            instrument.max_leverage.unwrap_or(DEFAULT_MAX_LEVERAGE),
                        ),
                    }),
                    "option" if venue.as_str() == DERIVE => {
                        let (Some(strike), Some(expiry_micros), Some(right)) = (
                            instrument.strike,
                            instrument.expiry_micros,
                            instrument.right.as_deref(),
                        ) else {
                            return Err(Unsupported::NoReferenceData);
                        };
                        Ok(Product::Option {
                            strike,
                            expiry_micros,
                            call: right == "call",
                            base: instrument.base.clone(),
                        })
                    }
                    other => Err(Unsupported::Unsupported(format!(
                        "{venue} {other} contracts are not paper traded"
                    ))),
                }
            }
            other => Err(Unsupported::Unsupported(format!(
                "{other} has no quotes on the bus that paper trading fills against"
            ))),
        }
    }

    /// The newest quote, if it arrived within `stale` of `now` and nothing
    /// forbids filling from it.
    pub fn fresh_quote(&self, now: i64, stale: i64) -> Option<&Quote> {
        if self.unfillable_until.is_some() {
            return None;
        }
        self.quote
            .as_ref()
            .filter(|(_, at)| now - at <= stale)
            .map(|(quote, _)| quote)
    }

    /// The mid of the newest quote with both sides.
    pub fn mid(&self) -> Option<Num> {
        let (quote, _) = self.quote.as_ref()?;
        Some((quote.bid_px? + quote.ask_px?) / Num::TWO)
    }

    /// The price a holding is valued at: the venue's mark, or the quote's mid
    /// where the venue states no mark (Robinhood Crypto), with its time.
    pub fn valuation(&self) -> Option<(Num, i64)> {
        self.mark.or_else(|| {
            let at = self.quote.as_ref()?.1;
            Some((self.mid()?, at))
        })
    }

    /// The valuation, only where it is no older than `stale`.
    pub fn fresh_valuation(&self, now: i64, stale: i64) -> Option<Num> {
        self.valuation()
            .filter(|(_, at)| now - at <= stale)
            .map(|(price, _)| price)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use galata_wire::{Clipped, Gap, GapCause, Series};

    fn quote(bid: i64, ask: i64) -> Event {
        Event::Quote(Quote {
            bid_px: Some(Num::from(bid)),
            ask_px: Some(Num::from(ask)),
            bid_sz: Some(Num::ONE),
            ask_sz: Some(Num::ONE),
            bid_spread: None,
            ask_spread: None,
        })
    }

    #[test]
    fn a_gap_forbids_filling_until_a_quote_after_it() {
        let mut market = Market::default();
        market.take(&quote(99, 101), 10);
        assert!(market.fresh_quote(10, 5).is_some());
        market.take(
            &Event::Gap(Gap {
                series: Series::Quotes,
                from_micros: 11,
                to_micros: 20,
                cause: GapCause::SessionLost,
                clipped: Clipped::Continuous,
                dex: None,
            }),
            21,
        );
        assert!(
            market.fresh_quote(21, 100).is_none(),
            "nothing fills across a gap"
        );
        market.take(&quote(99, 101), 22);
        assert!(
            market.fresh_quote(22, 5).is_some(),
            "the next quote after it clears it"
        );
    }

    #[test]
    fn a_stale_quote_is_not_fresh() {
        let mut market = Market::default();
        market.take(&quote(99, 101), 10);
        assert!(market.fresh_quote(16, 5).is_none());
        assert_eq!(market.mid(), Some(Num::from(100)));
    }

    #[test]
    fn a_spot_market_is_valued_at_its_mid() {
        let mut market = Market::default();
        market.take(&quote(99, 101), 10);
        assert_eq!(market.valuation(), Some((Num::from(100), 10)));
    }
}
