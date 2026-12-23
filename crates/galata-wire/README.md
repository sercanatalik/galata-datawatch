# galata-wire

**The shared vocabulary of Galata: how an instrument is named, what a dataset
is, and what a normalised market-data event carries.**

Every Galata component speaks these types: capture, the tape, the broker, the
operator UI, and the research and trading layers to come. The crate links
`serde`, `serde_json`, `rust_decimal` and `thiserror`, and nothing else. A
process that only needs to *name* an event should not have to pull in a
columnar format to do it.

```toml
galata-wire = "0.1"
```

## Example

```rust
use galata_wire::{Envelope, Event, Quote, Ticker, Venue};

let envelope = Envelope::new(
    Venue::new("hyperliquid")?,
    Ticker::new("BTC")?,
    Some(1_758_326_400_000_000),   // venue time, when the venue states one
    1_758_326_400_012_000,          // our receipt time
    Event::Quote(Quote::default()),
);
# Ok::<(), galata_wire::TokenError>(())
```

## What is in the crate

| Type | Purpose |
|---|---|
| `Venue`, `Ticker` | validated identifiers; a character that would break a path or a subject is refused at construction |
| `Kind`, `Series` | datasets (`quotes`, `trades`, `candles`, `funding`, `marks`, `gaps`, …) and the series a venue declares |
| `Envelope` | one normalised event: venue, ticker, optional venue time, receipt time |
| `Event` | market events (`Trade`, `Quote`, `Book`, `Candle`, `Funding`, `Mark`), on-chain events (`Transfer`, `Mint`, `Reorg`), and the record's own facts (`Gap`, `Unparsed`, `Session`, `Instrument`) |
| `booking::Booking` | what happened on an account, in one form for every venue: a fill, funding, a fee, an option's settlement, a transfer, an opening balance or a correction |
| `booking::Terms` | what an instrument is: spot, perpetual or option, with its underlying, currencies, multiplier and an option's strike, right and expiry |
| `booking::Attribution` | which strategy owns an order or an opening balance, kept apart from the booking |
| `Num` | a decimal amount |

## Bookings

P&L and risk read a `Booking` and never a venue's own conventions, so its signs
are the same everywhere:

| Field | Positive | Negative |
|---|---|---|
| a quantity | bought | sold |
| an amount: funding, a transfer, settlement cash | received | paid |
| a fee | charged | a rebate |

- **Unknown is absent.** A price, fee or entry the venue did not state is
  `None`, never zero.
- **A name says nothing.** What an instrument is comes from its `Terms`, not
  from its ticker.
- **One event, one id.** `Booking::id` is read from the booking: a fill's trade
  and order ids, a payment's instrument, time and amount, an option's expiry. A paper
  account's epoch is part of it.
- **A correction is a new booking** that names the one it replaces. The
  original stays as it was.

```rust
use galata_wire::booking::{Booking, Detail, Funding, InstrumentId, Money};
use galata_wire::{Account, Num, Venue};

let received = Booking {
    venue: Venue::new("hyperliquid")?,
    account: Account::new("example")?,
    epoch: None,                            // a paper account's, where it is one
    at_micros: 1_758_326_400_000_000,
    recv_micros: 1_758_326_400_012_000,
    detail: Detail::Funding(Funding {
        instrument: InstrumentId::new(Venue::new("hyperliquid")?, None, "BTC"),
        amount: Money::new(Num::new(125, 2), "USDC"),   // 1.25 received
    }),
};
assert_eq!(received.id(), received.clone().id());
# Ok::<(), galata_wire::TokenError>(())
```

## Design rules

- **No floats for money.** `Num` is a `rust_decimal` that serialises as a
  string, so an amount round-trips exactly through JSON, the broker and a
  browser. No type that crosses a contract holds an `f64`.
- **Venue time is optional.** Many venue messages carry no timestamp. The
  envelope leaves that field empty rather than substituting the receipt time,
  which would turn missing information into a latency of zero.
- **Gaps are events.** An absence is a `Gap` with a cause and bounds, never
  something inferred from missing rows.

## Part of Galata

galata-wire is one of four crates in [galata-datawatch], the data layer of
Galata, a low-latency algorithmic trading framework in Rust. See the
[project README][galata-datawatch] for the architecture and roadmap.

Licensed under MIT.

[galata-datawatch]: https://github.com/sercanatalik/galata-datawatch
