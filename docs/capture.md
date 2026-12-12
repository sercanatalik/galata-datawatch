# Capture: architecture and venues

## Architecture

Each venue runs as its own capture process, and every payload follows one
path through it:

```text
  transport ─bytes─▶ Archive ──▶ Adapter::normalise ──▶ Envelope ──▶ Sink (NATS)
  (stream │ poll    (fsync,       (pure: no clock,       (galata-wire)
   │ block range)    rename)       no I/O)
                        │
                        └──────────▶ galata-tape-rebuild ──▶ tape (Parquet, by dataset)
```

- **The transport** sits above the venue seam and owns any credentials: a
  long-lived WebSocket stream, a signed REST poll, or paging a chain by block
  range.
- **`Adapter`** is the venue seam, and it is pure. It turns bytes into
  events, classifies failures, and declares the venue's subscriptions,
  symbols and limits. It never sees a socket or a clock, and it defines no
  method that places, cancels or amends an order.
- **Archive, normalise, emit** is implemented once, in `ingest`, so the order
  holds by construction rather than by convention.
- **Positions** are generalised in `galata-segments` as
  `Cursor::{Time, Block, Seq}`, which makes a blockchain venue a first-class
  source rather than a special case.

**A silence is not a gap; a dead connection's is.** A connection can die
without closing — a change in the host's network did exactly that to a
container's on 2026-11-25 — and a quiet market and a dead connection deliver
the same nothing. What tells them apart is the venue's keepalive:

- **A quiet market on a live connection is never a gap**, however long.
- **A venue that declares how soon it answers its keepalive**
  (`ConnectionPolicy::reply_secs`; Hyperliquid answers its 20-second ping
  within 10 seconds) is dead once one goes unanswered for that long, with no
  frame of any kind since. Capture records a `session_lost` gap for every pair,
  each from its own last receipt, and connects again at once. A death is found
  within the keepalive interval plus the reply time.
- **A handover claims continuity only across a live connection.** The one being
  replaced is asked to show it is alive after its replacement is subscribed;
  if it shows nothing within the reply time, its silence is a `session_lost` gap
  up to the replacement's subscription, not coverage.
- **A venue that declares no reply time** has nothing inferred from its silence.
- **A restart is a gap for every pair the set held**, from the last durable
  receipt to the start, with the cause `downtime` after a clean stop and
  `crash_unflushed` after a kill, then to each pair's subscription. A pinned
  pair's is published at the start. A watched pair joins the set when the
  watchlist is read, so its gap is published then, for each pair the record
  held in the day before the restart; one added while capture was down starts
  at its add, with no gap (`record-restart-gaps-for-watched-pairs`). Until
  2026-12-01 only pinned pairs had one: a restart of `derive-xyz`, which pins
  nothing, left its four pairs' 20 s unmarked.

Normalised events are published on NATS as `markets.<venue>.<ticker>.<kind>`,
and each capture reports its own health on `status.<venue>`. The two roots are
granted separately, so a dashboard can read status without the market-data
firehose.

**The broker keeps a window of the bus.** JetStream holds two hours of market
data, so a consumer replays from where the hourly tape ends and then follows
live; each venue's latest status; and, for the ledger's change, a complete
seven-day stream of account data under `accounts.<venue>.<alias>.<kind>`. The
streams are declared beside the grants and applied by the broker's own start
(`galata-bus`); see [`galata-broker`](../crates/galata-broker).

**The market window is lossy, and every hole in it is declared.** Capture
drops an event from the bus, never from the record, when its queue to the
broker is full or a publish is refused. It keeps the earliest and latest
receipt time dropped, and sends, for every pair it covers, a gap with the
cause `unpublished` over that span:

- **`unpublished` means the record holds what the bus did not carry.** A
  consumer that meets one fetches the span from history. Every other gap cause
  says the data exists nowhere.
- **Where the hole is.** Sent just before the first event received after the
  span, or, if none comes, once a publish succeeds with the queue empty: what
  the queue still held from before the span is published first, so a
  consumer reading in order meets the declaration between the last event
  before the hole and the first after it.
- **Sent on the bus and never archived**, so the tape never holds one.
- **Every pair, over the whole span.** A consumer of one instrument meets the
  hole on that instrument's own subject; where only some pairs dropped, the
  declaration overstates the loss, which is the safe direction.
- **Never dropped to make room for data.** A declaration that cannot be sent
  stays pending and is merged with the next span.


## Venues

```sh
cargo add galata-datawatch --features rh-chain
```

| Feature | Venue | Source | Credential | Instruments (v0.1) |
|---|---|---|---|---|
| `hyperliquid` | Hyperliquid perps, including the HIP-3 `xyz` dex | WebSocket stream | none | BTC, ETH, HYPE, `xyz:WTIOIL`, `xyz:XYZ100`, `xyz:GOLD` |
| `rh-chain` | Robinhood Chain (Arbitrum Orbit L2, chain 4663) | block cursor over `eth_getLogs`, bounded at finalized | provider RPC key | tokenized equities |
| `rh-crypto` | Robinhood Crypto Trading API | signed REST poll (Ed25519) | API key + private key | top of book |
| `derive-xyz` | Derive (derive.xyz) options | WebSocket stream, with reference data by REST | none | named options, and each underlying's index and perpetual |

**What a venue captures is its pinned set and the shared watchlist**
(`dynamic-watchlist-on-bus`). The instruments in `datawatch.toml` are pinned:
always captured, never removed but by an edit and a restart. Beside them,
Hyperliquid's and Derive's captures follow the watchlist, a key-value bucket
on the bus (`WATCHLIST`) that galata-markets alone writes: add or remove an
instrument there, through galata-markets' `/v1/watchlist`, and capture follows
it within seconds, with no restart. A change rebuilds the venue's adapter for
the new set and hands over to a connection subscribed with all of it, as a
Hyperliquid session rotation does, so the instruments that stay see no gap.
An added instrument's record starts at the add, and on Hyperliquid its
history is walked at the walk's share of the budget: the subscribed bar width
from the cold start's depth, each `walk_candles` width for its whole reach. A removed one is listed under `left` with the reason `removed`, and
its silence is not a gap. An entry the venue's own latest listing does not
show active is never subscribed, and the status file's `watchlist` names it
with why — an unlisted coin makes Hyperliquid hang up on every subscription.

**A walked bar width resumes from the record** (`capture-history-walk`). The
widths in `walk_candles` are fetched, never subscribed. On boot each is asked
per instrument from the newest closed bar of it that a fetched page in the
record holds, less a minute's overlap: one request of about 21 weight on
Hyperliquid. Capture reads the record's fetched candle pages backwards from
now to find that bar, in the archive and in staging, no further back than
`cold_start_days`, before the stream connects; the log states how long the
read took. An instrument or a width with no bar found is asked for its whole
reach, 104 weight for a full page. The status file's `walked` lists each
instrument and width with `resumed` (false is the whole reach), where the ask
started and the bars returned. Two things follow:

- A hole older than the newest held bar is not refilled at boot. Before this,
  the whole-reach ask on every boot refilled one by accident. Such a hole
  comes from a history fill that failed, which the log names when it happens.
- Where the newest held bar is older than the oldest the venue still serves,
  the bars between are gone from the venue. The log names the span and the
  status states it (`unrecoverable_from_micros`, `unrecoverable_to_micros`).
  That bar is only found inside `cold_start_days`; an outage longer than that
  is asked whole and names no span.

The subscribed width and the funding depth are as before: the first resumes
from the record's receipt clock, the second is asked on every boot.

**No cap of galata's own.** A set is refused only past the venue's own
stated limit: Hyperliquid's 1000 websocket subscriptions per address, half
of it kept for a handover's second connection. Derive states none.

**Each capture publishes what its venue lists** on `listings.<venue>.<part>`
(`venue-listings`): every perpetual on each captured Hyperliquid dex, from the
`meta` it reads every five minutes, and every live Derive option per
underlying, read every thirty minutes from `public/get_all_instruments`. An
add to the watchlist is checked against it.

**Derive's instruments expire.** An option is named in full
(`BTC-20261225-60000-P`), and each option leaves the set at the hour the
venue states: the status file lists it under `left`, the others keep
capturing, and nothing rolls the slot to another option. A start where every
pinned option has expired keeps running with nothing subscribed, and follows
what the watchlist adds. One
ticker payload a second becomes three rows: the top of book in `quotes`, the
mark, index and open interest in `marks`, and the venue's own implied
volatility and greeks in `option_pricing`. Public trades are not captured.

Beside the options, and declared by nobody, the venue's capture follows each
underlying in the set: its index (`BTC-USD`, in `marks`) and its perpetual
(`BTC-PERP`: its top of book in `quotes`, its mark in `marks` and its funding
rate in `funding`). Each follows its underlying's options in and out of the
set, the watchlist's as well as the pinned. A perpetual the venue does not list is left out and said so on the status file; the options start
without it. Book depth is not captured.

Hyperliquid captures `bbo`, trades, candles and `activeAssetCtx`. Its `bbo`
and rh-crypto's `best_bid_ask` share one `quotes` dataset, so a cross-venue
quote comparison is a single-table query.

**Every venue's reference data is in one format** (`instruments`): galata's
ticker beside the venue's own symbol and dex, the contract, base and quote,
and the venue's price, size and margin rules, each stated as the venue states
it and absent where it states nothing. `Instrument::price_is_valid` tells
whether a price is one the venue takes, from the row alone. A row carries the
moment it was read, so the tape answers what an instrument's terms were then.

- **Hyperliquid** reads each captured dex's `meta` at capture's start and
  every five minutes, one request per dex, and records a row per captured
  coin. Its prices have no fixed tick: `tick_size` is the finest grid its
  decimal places allow, `10^-(6 - szDecimals)`, and `price_figures` (5) caps
  a price's significant figures, a whole number excepted. Its minimum order is
  a value, `min_notional` (10 in the dex's collateral), with `min_size` the lot
  size. `max_leverage` and `isolated_only` are the venue's own. The two rules
  the venue documents and serves nowhere, the five figures and the minimum
  value, are named constants in the adapter. The quote is the dex's collateral
  token, named through the venue's canonical tokens (`USDC`); one not known
  here is left empty. A coin the venue has delisted is recorded inactive and
  leaves the set.
- **Derive** reads each instrument's reference data every five minutes, with
  a fixed `tick_size`, a size minimum, and its venue symbol; it states no
  significant-figure cap, value minimum or leverage, so those are absent.
- A reference read that fails is said once, capture goes on, and it is asked
  again at the next interval; its return is said once too.

**A venue can live in your own crate.** `Adapter`'s documentation carries a
worked example that compiles.
[`tests/out_of_tree_venue.rs`](../crates/galata-datawatch/tests/out_of_tree_venue.rs)
checks that claim: cargo builds the file as a separate crate, so it sees only
what an outside user sees. If a venue needs something private, the compiler
names it. docs.rs builds with `all-features = true`, so every venue is
documented and each gated item shows the feature it needs. A streaming venue
of your own states whether it answers its keepalive, and how soon
(`ConnectionPolicy`'s `reply_secs`); `None` keeps its silence uninterpreted.
