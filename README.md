<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo-on-dark.svg">
  <img src="assets/logo.svg" alt="" width="72" align="right">
</picture>

# galata-datawatch

[![check](https://github.com/sercanatalik/galata-datawatch/actions/workflows/check.yml/badge.svg)](https://github.com/sercanatalik/galata-datawatch/actions/workflows/check.yml)
[![MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE-MIT)
[![Rust 1.98+](https://img.shields.io/badge/rust-1.98%2B-b7410e.svg)](rust-toolchain.toml)
[![crates.io](https://img.shields.io/crates/v/galata-datawatch.svg)](https://crates.io/crates/galata-datawatch)

**Multi-venue market data capture and Parquet archival, in Rust.**

galata-datawatch captures market data from several venues. Every payload is
stored verbatim before anything parses it, gaps are recorded as explicit
events, and a queryable Parquet tape can be rebuilt from that archive at any
time. It is the data layer of **Galata**, a low-latency algorithmic trading
framework.

> **Status: 0.1.0, published 2026-09-29.** Capture, the archive, the tape,
> the broker, vault integration and scheduled maintenance are all built, and
> the reference deployment runs them as launchd services. The four crates are
> on crates.io. See the [Roadmap](#roadmap).

---

## Contents

- [Galata at a glance](#galata-at-a-glance)
- [Design principles](#design-principles)
- [Architecture](#architecture)
- [The crates](#the-crates)
- [Venues](#venues)
- [Quick start](#quick-start)
- [Storage layout](#storage-layout)
- [Querying the tape](#querying-the-tape)
- [The account ledger](#the-account-ledger)
- [Paper trading](#paper-trading)
- [Operations](#operations)
  - [Configuration and secrets](#configuration-and-secrets)
  - [Scheduled maintenance](#scheduled-maintenance)
  - [Running as services](#running-as-services)
- [Development](#development)
- [Publishing](#publishing)
- [Roadmap](#roadmap)
- [Related repositories](#related-repositories)
- [Licence](#licence)

---

## Galata at a glance

Galata is a Rust framework for low-latency algorithmic trading. It covers the
whole path from market data to orders:

1. **Multi-venue market data capture.** This repository.
2. **Research.** The record loaded with its semantics applied once, and
   studies judged against selection (the Deflated Sharpe Ratio, the
   Probability of Backtest Overfitting). A strategy is tested only against the
   data it could have seen at the time.
3. **Signal generation.** Features and signals are computed from the tape and
   can be reproduced from the archive.
4. **Deterministic portfolio risk controls.** Plain, auditable code that sits
   between every decision and every order. No model can override it.
5. **Agentic strategy execution.** A fine-tuned decision model turns market
   signals into calibrated probabilities. Execution agents act on those
   probabilities, inside the limits the risk layer sets.

Every layer after the first reads from the record this repository keeps, so
the record has to be complete and replayable, and it has to state its gaps.
Backtests and live runs therefore work from the same bytes.

### Infrastructure

```mermaid
flowchart LR
    subgraph Venues
        HL["Hyperliquid<br/>WebSocket"]
        RHC["Robinhood Chain<br/>eth_getLogs"]
        RHX["Robinhood Crypto<br/>signed REST"]
        DRV["Derive options<br/>WebSocket"]
    end

    subgraph DW["galata-datawatch"]
        CAP["capture<br/>one process per venue"]
        ARC[("archive<br/>the record")]
        TAPE[("tape<br/>rebuildable cache")]
    end

    VAULT["galata-vault<br/>config + secrets"]
    NATS{{"NATS<br/>markets.* · status.*"}}
    FLOWS["cereyan<br/>scheduled maintenance"]
    RES["galata-research<br/>research + studies"]

    subgraph Next["Planned layers"]
        SIG["signals"]
        RISK["risk controls"]
        EXEC["decision model<br/>+ execution agents"]
    end

    HL & RHC & RHX & DRV --> CAP
    VAULT -. boot-time config .-> CAP
    CAP -- "verbatim, before parsing" --> ARC
    CAP -- normalised events --> NATS
    FLOWS -- compact · rebuild · watch --> ARC
    ARC -- galata-tape-rebuild --> TAPE
    TAPE --> RES --> SIG --> RISK --> EXEC
    NATS -. live .-> SIG
```

| Component | Role | Repository |
|---|---|---|
| **galata-datawatch** | capture, the archive, the tape, the broker vocabulary | this one |
| **galata-vault** | end-to-end-encrypted configuration and secrets; the single source of both | [sercanatalik/galata-vault](https://github.com/sercanatalik/galata-vault) |
| **cereyan** | the scheduler that runs compaction, tape rebuilds and health checks | [sercanatalik/cereyan](https://github.com/sercanatalik/cereyan) |
| **NATS** | the live bus that downstream strategy processes subscribe to | [nats.io](https://nats.io) |
| **galata-research** | the record as polars or DuckDB with its semantics applied once, and marimo studies judged by DSR and PBO | [sercanatalik/galata-research](https://github.com/sercanatalik/galata-research) |

---

## Design principles

| Principle | What it means in practice |
|---|---|
| **Archive first** | Every payload lands verbatim before a parser sees it. A parse bug costs a re-run, never the data. |
| **Gaps are events** | Every absence is written down with its cause and bounds. Nothing is inferred from missing rows. |
| **The frontier is a listing** | "How far am I durable?" is answered from directory entries, with no Parquet decode. |
| **Venues are features** | A venue that is not compiled in cannot be reached, and a guard checks that. |
| **The tape is a cache** | Delete it and `galata-tape-rebuild` writes it again, byte for byte, from the archive. |
| **No float money** | Prices and sizes are decimals end to end. A guard fails any `f64` on a money path. |
| **The loop owns the clock** | Adapters are pure and clockless, so every normalisation can be replayed in a test. |

---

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
(`galata-bus`); see [`galata-broker`](crates/galata-broker).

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

---

## The crates

| Crate | Holds | Links |
|---|---|---|
| [`galata-wire`](crates/galata-wire) | the vocabulary: `Envelope`, `Event`, `Kind`, `Series`, `Ticker`, `Num` | `serde` only |
| [`galata-broker`](crates/galata-broker) | `Publisher`/`Subscriber`, subjects, identities and grants, the NATS implementation | `galata-wire` |
| [`galata-segments`](crates/galata-segments) | durable Parquet segments: write, sync, rename, compact | `arrow`, `parquet` |
| [`galata-datawatch`](crates/galata-datawatch) | the record, the venue seam, the capture loop, the tape, the operator binaries | all three |

A downstream process that only needs to *hear* market data takes the first
two, and links no columnar format:

```toml
galata-wire   = "0.1"
galata-broker = "0.1"
```

`crates/galata-datawatch-vault` is an unpublished fifth member. It keeps the
vault integration in the workspace so that a guard can prove the four
published crates link none of it.

`crates/galata-book`, also unpublished, holds the rules the services share:
what a holding is a holding of (its risk factor, leg and units, through the
committed `[risk_assets]` table), a Hyperliquid spot pair named by its token,
and how fills become positions, in exact decimals. galata-risk, galata-markets
and galata-paper use it, and galata-quant's `valuation` for the arithmetic of
value (`consolidate-valuation`).

### Binaries

| Binary | Purpose |
|---|---|
| `galata-datawatch` | capture one venue, with configuration from a file |
| `galata-datawatch-vault` | the same, with configuration and secrets fetched from galata-vault at boot |
| `galata-ledger` | record one venue's declared accounts: margin, positions, balances, borrowing and history ([The account ledger](#the-account-ledger)) |
| `galata-session-key` | make a Derive session key, its private half to a pipe only (`scripts/make-derive-session-key.sh` hands it to the vault); behind `derive-xyz` |
| `galata-tape-rebuild` | project the archive into the tape; `--replace` rebuilds a venue's range |
| `galata-compact` | merge the small segments of closed days, and with `--closed-hours` of today's closed hours (never the open hour) |
| `galata-watch` | judge the record's freshness and completeness, per venue |
| `galata-retain` | report, and optionally delete, what a retention horizon would expire |
| `galata-signals-commit` | check one run of computed signals against the dataset's schema and write it to the tape |
| `galata-risk` | measure the whole book across every venue from galata-markets with galata-quant (1-day VaR 99%, gross, each factor's share), counting perpetuals, options by their delta, and spot balances and collateral named through the committed `[risk_assets]`; state each factor's basis breakdown (spot, perp, options, net) and, beside the VaR, the options' gamma loss at 99% and vega loss at the overlay's `[risk] vega_shock_points` (default 5); evaluate the owner's three limits from the overlay's `[risk]`, and publish schema 2 to `risk.>`; state each strategy's VaR alone and share of the book's, and measure each paper account as a book of its own under `risk.paper.<alias>.figures`, never in the book's (`add-strategy-risk`); `--print-once` measures once with no bus (`add-risk-controls`, `extend-book-risk`) |
| `galata-quant-signals` | compute `varcov`'s EWMA horizons (30m, 1d, 1w) and what is derived from their Σ with [galata-quant](https://github.com/sercanatalik/galata-quant), and write them to the tape; refuses a run already there |
| `galata-bus` | the broker's process: applies the stream table once the server answers, and is `nats-server` meanwhile |
| `galata-margin` | advise where to place an option on Derive and its perpetual hedge, and what each placement costs against the owner's book ([Margin advice](#margin-advice)); acts on nothing |
| `galata-paper` | execute paper orders against the bus's market data and publish each paper account as `accounts.paper.<alias>.<kind>` ([Paper trading](#paper-trading)); reaches no venue |

---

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
history is walked from the cold start's depth at the walk's share of the
budget. A removed one is listed under `left` with the reason `removed`, and
its silence is not a gap. An entry the venue's own latest listing does not
show active is never subscribed, and the status file's `watchlist` names it
with why — an unlisted coin makes Hyperliquid hang up on every subscription.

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
[`tests/out_of_tree_venue.rs`](crates/galata-datawatch/tests/out_of_tree_venue.rs)
checks that claim: cargo builds the file as a separate crate, so it sees only
what an outside user sees. If a venue needs something private, the compiler
names it. docs.rs builds with `all-features = true`, so every venue is
documented and each gated item shows the feature it needs. A streaming venue
of your own states whether it answers its keepalive, and how soon
(`ConnectionPolicy`'s `reply_secs`); `None` keeps its silence uninterpreted.

---

## Quick start

Requirements: Rust 1.98 (pinned by `rust-toolchain.toml`). NATS is optional
for local capture, and [uv](https://docs.astral.sh/uv/) is needed for the
scheduled flows.

```sh
git clone https://github.com/sercanatalik/galata-datawatch
cd galata-datawatch

cargo test                                   # no network access
cargo run --release --bin galata-datawatch   # capture Hyperliquid into var/archive
cargo run --release --bin galata-tape-rebuild -- --help
```

The capture binary reads [`config/datawatch.toml`](config/datawatch.toml),
the committed and annotated configuration, unless `GALATA_CONFIG` names
another file. A configuration that is absent, unparseable or out of bounds is
rejected at load, and the process exits non-zero before it does anything.

---

## Storage layout

```text
  var/archive/                    THE RECORD: one row per payload, verbatim,
   venue=hyperliquid/               before any parse was attempted
     kind=quotes/
       date=2026-09-20/
         t-1758326400000000_1758326460000000_4711_3.parquet
         failures/                  same sequence, no payload column

  var/tape/                       THE CACHE: one row per event, typed, by
   kind=quotes/                     venue time, rebuildable from the record
     date=2026-09-20/
       s-1790058447399177_1790058637809031.parquet
```

The archive is partitioned by venue, because its unit is the capture: a
venue's bytes are kept, replayed or dropped as one subtree. The tape's unit is
the dataset, so one dataset across every venue is a single prefix. In the
tape, `venue` is a column and deliberately not a directory level. Written
both ways, DuckDB's `hive_partitioning` flag decides which value a reader
sees, with no warning.

Segment filenames carry the range they cover and the fact that they are
durable. A segment is only named after its bytes have been synced, so readers
never see a half-written file. See
[`galata-segments`](crates/galata-segments/README.md).

---

## Querying the tape

The tape is plain, Hive-partitioned Parquet. DuckDB, polars and pyarrow read
it with no flags:

```sql
SELECT * FROM read_parquet('var/tape/kind=quotes/**/*.parquet');
```

| Dataset | Contents |
|---|---|
| `quotes` | top of book: bid/ask price and size |
| `trades` | executions, with the venue's `trade_id` |
| `candles` | OHLCV bars, live and walked back through venue history |
| `funding` | funding rates |
| `marks` | mark, index and oracle prices, and open interest |
| `gaps` | every known absence, with cause and bounds |

Two things to know before filtering:

- **`at_micros` is null when the venue did not timestamp the event.** That is
  common. Over a 24-minute run, 100% of `marks` and 89% of `funding` had no
  venue time, against 0% of `quotes` and `trades`. Filling in the receipt time
  would turn missing information into a latency of zero, so the column stays
  null, and `WHERE at_micros BETWEEN …` silently drops all of `marks`. Filter
  on `recv_micros`, or use the bounded reader.
- **An execution can arrive twice.** A venue that replays recent history on
  subscribe does so again on every reconnection: 1.55% of a 24-minute run,
  once per session rotation. Both receipts are recorded because both
  happened. Group on `trade_id` to count each execution once.
- **`candles` holds several intervals at once**: galata's live 1m bars, most
  of whose rows are updates to the forming bar, and the venue's 1h, 4h and 1d
  bars walked back through its history. Filter on `interval` before grouping
  on `at_micros`, or a venue hourly bar received later takes the minute it
  shares.

### Candles at a period

`tape::bars` builds candles at 1m, 3m, 5m, 15m, 30m, 1h, 2h, 4h, 8h, 12h or
1d from the `candles` dataset, exactly, in the tape's own decimal units. It is
what galata-markets serves (`add-galata-markets`), and the one place a bar is
built, for a history read and a live stream alike.

- **The source is chosen, never mixed.** A bar is built from the finest held
  interval that divides its period and covers it with final bars; failing
  that, the finest with any bars in it. A venue hourly bar beside 59 of 60
  final minutes is the complete answer; for the hour still forming, galata's
  live minutes are. A 5m bar is never made from an hourly one.
- **Each source bar at its latest version**: the row received last for its
  interval and moment.
- **A bar says what it is**: its source interval, how many source bars it
  holds against how many its period does, whether a recorded gap touches it,
  and whether every source bar in it was final. One missing its first or last
  minute is incomplete by construction.
- **Aligned to UTC, and whole**: a bar begins at a multiple of its period
  from the epoch (a day at 00:00 UTC), and a window selects whole bars, so a
  bar is the same in every answer.
- **A span no source covers is named, not filled**: 5m bars from before 1m
  capture began come back as an unsourced span, never as hourly bars.

---

## The account ledger

`galata-ledger <venue>` records the operator's own accounts, as `capture`
records markets: every answer archived verbatim before anything reads it, a
missed read recorded as a gap, and **nothing computed** from what the venue
states. It reads Hyperliquid by address, with no key, and Derive with a
session key ([below](#derive-a-wallet-read-with-a-session-key)).

```text
  every snapshot_secs   per account and dex     clearinghouseState   ──▶ margin, positions
                        per account             spotClearinghouseState ──▶ balances,
                                                                         portfolio_margin, token_margin
                        per account             borrowLendUserState  ──▶ borrow_lend, lend_health
                        per account, every dex  frontendOpenOrders   ──▶ orders, ONE set per read
  every discover_secs   per master              subAccounts, userRole, userAbstraction
                        for the venue           spotMeta: names the tokens the two above refer to
  every events_secs     per account             fills, funding payments, ledger updates
                        per account             historicalOrders     ──▶ order_updates
                        per account             portfolio            ──▶ pnl_history, every window

  var/ledger/          THE RECORD, owner-only (0700): venue=/account=<alias>/kind=/date=
  var/ledger-tape/     ITS PROJECTION, owner-only: venue=/account=<alias>/kind=/rows.parquet
```

- **Under portfolio margin and unified account, the collateral is spot**: the
  margin row's account value is not the equity, and its `equity_not_held`
  says the collateral is recorded as balances. Under portfolio margin the
  venue also states its own portfolio-margin ratio and per-token ratios, which
  are recorded as stated (`portfolio_margin`, `token_margin`).
- **An account's state is read, not dated by the venue**: balances, borrowing
  and the portfolio figures carry their read's receipt as their time. A reader
  takes an account's newest rows of a kind with `ledger::project::newest`, so
  it never mixes one read's balance with another's.
- **Orders are state and events** (`add-account-vocabulary-orders`):
  - `orders` is the open orders of the newest read, every declared dex in one
    set, recorded only when every dex answered. A read that found none is a
    file of zero rows. Open orders never read are no file at all, so *nothing
    rests* and *nothing known* stay apart.
  - `order_updates` is each change of an order's status, once. Its identity is
    the order id, the status and the venue's time for the change.
  - `pnl_history` is each point of each window the venue states (`day`,
    `week`, `month`, `allTime` and their `perp` forms), once, by window and
    time.
  - Order type, trigger and status are the venue's own words, never mapped.
- **A market is named as the venue names it**: an order's and a fill's market
  is text, so a spot pair (`@107`, `PURR/USDC`) is kept. The fold counts spot
  fills apart (`spot_fills`), since a spot trade moves no perp position.
- **Its cost is declared**: each read's weight counts against `ledger_share`
  of the venue's budget, and a configuration that cannot afford its cadences
  is refused at load. Open orders cost 20 a dex each snapshot, and the order
  and PnL history 40 an account each events pass.
- **An address never names anything**: accounts are aliases (`main`, and
  `main_s1` for a discovered sub-account) in every path, subject and log.

**Real time** (`add-realtime-account-ledger`). Each ledger also holds its
venue's account stream, one connection for every account, and publishes what
it records to the bus's `ACCOUNTS` stream:

```text
  Hyperliquid   by address: state per dex, spot state, open orders, order
                updates, fills, funding, ledger updates (a ping each 30 s)
  Derive        public/login with the session key, then each bound
                subaccount's {id}.balances, .orders, .trades
  each frame    recorded first, verbatim, under ws/<channel>
  the bus       accounts.<venue>.<alias>.<kind>, as ledger-<venue>,
                read past a cursor (var/ledger/venue=<v>/publication.json)
```

- **Each event is published once**, by its identity, however often the
  venue repeats it or however it arrives, stream or REST.
- **Each state kind is published as one set**: every dex's newest rows
  together, at most one a second, and not again while it is unchanged.
  Hyperliquid pushes its state every 5 s, changed or not. An empty set is a
  message with no rows.
- **Nothing is counted until the stream acknowledges it.** A broker outage or
  a restart resumes from the cursor, in order. With no cursor yet, the stream
  begins at the record's end; history is the projection's.
- **REST is the backstop.** Every connection and reconnection reads each
  account's state and its events at once, and the cadenced reads go on.
  - A Hyperliquid order update or fill, which does not carry the whole
    order, asks for the order history at once.
  - A Derive frame asks for the wallet's snapshot at once.
- **The ledger compacts its own record** hourly: nothing else can read its
  root.
- **Its stream is on the status surface**, per account: `stream_connected`,
  `stream_connected_micros`, `stream_frame_micros`, `stream_down_micros`. The
  health judge warns `stream-down` once it has been down a minute.
- **Its identity is `ledger-<venue>`**, password
  `GALATA_BROKER_PASSWORD_LEDGER_<VENUE>`. It may publish only
  `accounts.<venue>.>` and hear only its own inbox. A `[broker]` that refuses
  it stops the ledger; one that does not answer is published to once it does.

### Derive: a wallet, read with a session key

Built with `--features derive-xyz`. An account with `venue = "derive-xyz"`
names the Derive wallet and the session key that signs its reads, and no
dexes:

```toml
[ledger.account.owner]
venue = "derive-xyz"
# The Derive wallet the key is registered to. NOT the address the owner signs
# in with: a request naming that one is refused by Derive's gateway with a bare
# 403. `public/get_wallets_from_session_key` names it from the key's address.
address_var = "GALATA_LEDGER_DERIVE_WALLET"
session_key_var = "GALATA_LEDGER_DERIVE_SESSION_KEY"
# Days before the key expires from which the status warns. 14 when absent.
session_key_warn_days = 14
```

```text
  boot, and every discover_secs   public/get_wallets_from_session_key  the key is the wallet's, or nothing is signed
                                  private/session_keys                 its scopes and expiry
                                  private/get_subaccounts              subaccounts, bound to owner_s1, owner_s2, …
  every snapshot_secs             private/get_all_portfolios           ──▶ margin_state, position_state, collateral,
                                  ONE request per wallet                   orders, per subaccount
  every events_secs               private/get_order_history            ──▶ order_updates
                                  private/get_trade_history            ──▶ fills
                                  private/get_funding_history          ──▶ funding_payments
                                  private/get_subaccount_value_history ──▶ pnl_history, window "3600"
                                  each wallet-wide, a whole window
```

- **The key.** Make one with `scripts/make-derive-session-key.sh`, which hands
  its private half straight to the vault and prints the public address; or
  make it in Derive's interface and enter the private half at `gv set`'s
  hidden prompt. Register the address on the wallet with the owner's
  subaccounts, an expiry, and no scope beyond trading.
- **What the key may hold**: protocol scopes under `trade`, and the off-chain
  `account_info` and `block_trade`. One key serves the ledger and the owner's
  trading (`add-derive-account-ledger`, design D4); the ledger itself places,
  amends and cancels no order. It refuses to start, or stops at the next
  discovery, naming the reason, when the key holds anything else
  (`withdraw`, `transfer:…`, `liquidate`, `set_session_key`, `vault:…`,
  `admin`, or a scope Derive adds later), is registered to another wallet,
  is not listed, has expired, or could not be checked.
- **Its expiry is on the status surface** (`key_expires_micros`), with a
  `key_warning` once fewer than `session_key_warn_days` remain. Renew the key
  before then.
- **The margins are net**: a subaccount's `margin_state` initial and
  maintenance margin are what is left over the requirement, positive being
  headroom; a position's and a collateral's are each one's contribution
  (measured 2026-11-27, `design/measured.md`).
- **A subaccount's identifier never names anything**: it stays inside the
  archived answers, and the subaccount is `owner_s1` in every path and status.
  The wallet's answer is recorded under the wallet, and projected under each
  subaccount.
- **A subaccount's label is its name**: each snapshot gives each bound
  subaccount's label as the owner set it on derive.xyz, recorded as a rename
  of its binding when it changes and projected as its `accounts` dataset,
  which galata-markets serves as the account's `name`. The alias `owner_s1`
  never changes with it. Discovery's listing carries no labels, and keeps the
  name a snapshot gave.
- **Its history is read a whole window at a time**: every page of the window,
  recorded under the wallet only when every page answered. A window with a
  missing page is a gap for each subaccount.
  - Trades, funding and value points are read from the newest the record
    holds, so a missed window is read again by the next.
  - Orders reach back 30 days every time, since Derive states an order once,
    at its latest status, and it changes after it appears. A change superseded
    between two reads is not seen.
  - The value history is asked hourly, and its points are each subaccount's
    value and margins as stated. Derive states no PnL, and none is computed.
- **Its cost**: Derive allows 300 reads a minute per wallet, shared with the
  owner's own use. A rate refusal's stated wait holds the venue, and a
  snapshot due inside it is a throttled gap. The four history windows cost a
  read each, a page each as measured.

---

## Margin advice

`galata-margin advise` compares where to place a Derive option's perpetual
hedge: all beside the option on Derive, all on Hyperliquid, or split. Each
placement is costed against the owner's real book, and the cheapest inside
the owner's cap is proposed (`add-cross-venue-margin-optimiser`).
**It advises and does nothing else**: it names no request that places,
amends or cancels an order or moves funds, which `tests/acts_on_nothing.rs`
holds.

```sh
gv run --env galata-datawatch/mainnet \
  --only GALATA_LEDGER_DERIVE_WALLET,GALATA_LEDGER_DERIVE_SESSION_KEY,GALATA_LEDGER_FINGERPRINT_KEY -- \
  target/release/galata-margin advise --option BTC-20261225-60000-P --size -1 --price 2100 \
    --hedge-size -0.47 --derive owner_s3 --hyperliquid main          # --json for the same figures, exactly
```

| Term | Where it comes from |
|---|---|
| Derive's margin | Derive's own simulation of the subaccount with the option and the hedge's part added (`private/get_margin`), the fall in net initial margin |
| Hyperliquid's margin | computed: `size × mark / leverage`; under portfolio margin, maintenance from the venue's published ratio, checked against the ratio it states and labelled an estimate while they disagree |
| Buffer | the notional held on Hyperliquid times Derive's largest spot shock for the underlying (BTC 14%) |
| Execution | each venue's book, read when advice is asked for, walked at the part's size |
| Funding | each venue's current hourly rate, read when advice is asked for, over the declared holding period |

**Every figure says where it came from** (`v` the venue, `c` computed, `c*`
an estimate) and how old its account snapshot is. A snapshot older than the
declared bound gives no figure, and says so. A placement missing any term is
shown incomplete and never proposed.

**The key is the ledger's.** One Derive session key serves the ledger and
the owner's trading, so it holds `trade:all`. At start the optimiser asks
the venue for the key's scopes and applies the ledger's own rule: trading
scopes, `account_info` and `block_trade` are accepted, and anything that can
move funds is refused by name. Make the key as the ledger section above
says. A key with no scopes at all is read-only, and serves too.

**Its settings are the owner's**: a `[margin]` block, every key required and
bounded, an unknown key refused. galata-datawatch holds it as written, so
every tool reading the document must be built from a tree that knows the
block before one is written (`config/datawatch.toml` shows it, commented):

```toml
[margin]
session_key_var = "GALATA_LEDGER_DERIVE_SESSION_KEY"
agreement_tolerance = "0.001"   # of the portfolio margin ratio; 310 snapshots agreed within it
snapshot_age_secs = 900         # no shorter than the ledger's snapshot_secs
split_pct = [25, 50, 75]        # the hedge's share on Derive, 1 to 5 of them
funding_hours = 168             # the holding period funding is counted over
venue_cap_pct = 100             # the largest share of the hedge one venue may hold

[margin.accounts]
derive-xyz = ["owner_s3"]       # subaccounts, by the ledger's aliases
hyperliquid = ["main"]
```

---

## Paper trading

`galata-paper` executes **hypothetical** orders against the market data
already on the bus, and publishes each paper account in the account
vocabulary, so galata-markets, and every screen that reads it, shows a paper
account the way it shows a real one (`add-paper-trading`). It holds no venue
key and sends nothing to any venue.

```text
  client --POST /v1/paper/...--> galata-markets --checks--> paper.orders.<alias>  (PAPER_ORDERS)
                                                                    |
     markets.<venue>.<ticker>.{quotes,trades,marks,funding,         v
       option_pricing,instruments,gaps}  (MARKETS)  ------> galata-paper
                                                                    |
                         accounts.paper.<alias>.<kind>  (ACCOUNTS) <+--> var/paper-tape (projection)
```

- **A paper account is one cross-venue account**, `paper/<alias>`, with cash
  in USDC, a spot balance per asset, and one net position per instrument. Its
  epochs are `paper_epoch` ledger updates: creating it starts epoch 1, and
  each reset starts the next, cancelling its orders and dropping its holdings.
- **What it trades**: Hyperliquid perpetuals (every captured dex), Derive
  options and perpetuals, and Robinhood Crypto spot. Hyperliquid spot pairs and
  Robinhood Chain have no quotes on the bus and are refused as unsupported.
- **How it fills**, stated on every fill as `fill_model`:

  | | market order | resting limit |
  |---|---|---|
  | Hyperliquid | the opposite touch, up to its size, within 5% of mid; the rest cancelled | a public trade strictly through the limit, at the limit, up to the trade's size (`trade_through`); with no trade received for a minute, as this deployment captures none since 2026-11-24, at the touch (`touch`) |
  | Derive, Robinhood Crypto | the same | the opposite touch reaching the limit, at the limit, up to the touch's size (`touch`) |

  Liquidity is shared between paper orders in the order they were accepted.
  Nothing fills from data across a gap or an undelivered span, and a market
  order with no quote in the staleness bound (10 s on Hyperliquid, 30 s
  elsewhere) is cancelled as `no_market_data`.
- **Fees** are each venue's base tier, with their sources in
  [`crates/galata-paper/src/fees.rs`](crates/galata-paper/src/fees.rs).
  Robinhood Crypto's depend on an account tier nothing on the bus states, and
  are charged as zero.
- **Funding** is settled on each net perpetual position every hour, at the
  captured rate and mark. **An option expires** at its stated hour, settled at
  intrinsic against its underlying's index; with no index yet, it waits as
  `awaiting_settlement`.
- **Margin is simulated, and says so** (`margin_model: paper-simple-v1`): a
  perpetual takes its notional over its maximum leverage, a short option the
  greater of 10% of its index and its mark per contract, a long option and
  spot are paid in cash. Maintenance is half of initial. Below it the margin
  set says `below_maintenance`, and **nothing is ever closed for it**.
- **Every order carries a strategy**: the one it was placed with, or its
  venue's name.

**What it does not model**: queue position, book depth, latency, each venue's
own margin and liquidation, Derive's averaged settlement index (the point
index is used), and Derive's continuous funding (applied hourly).

**Its record** is `var/paper/` (owner-only): each command journaled and
synced before it is applied, with the market sequence it followed, and the
whole engine checkpointed every ten minutes of market time. A restart loads
the checkpoint, replays the market window from its sequence, and puts each
journaled command back where it was, so the same fills are made again; its
outputs are numbered, and the publication cursor keeps one already
acknowledged from going twice. A restart after the window has moved on says
which sequences it could not replay. **No paper order is read before the
replay has caught up.**

**Its identity is `paper`**, password `GALATA_BROKER_PASSWORD_PAPER`. It may
publish only `accounts.paper.>`, and read the market window and the paper
order stream; it cannot place a paper order. Only galata-markets publishes
`paper.orders.>`, and no ledger may be named `paper`. A paper account is
served only to the clients granted paper reads (`controlboard`, `operator`,
`risk`, `watcher`): galata-risk reads one to measure it apart from the real
book, and the watcher reads an algo's to post its trades
(`add-algo-trade-alerts`); neither can place or cancel on it.

**As a service**, `scripts/run-service.sh paper` (and `install-services.sh
paper`), from the markets image, with `var/paper` and `var/paper-tape` mounted
and its password from the vault (`mint-service-tokens.sh paper`). The two
folders are fixed while the deployment's capture and ledger images predate the
loader that accepts a `[paper]` table; the table below is read by galata-paper
and, from this change, accepted by every tool.

```toml
[paper]                           # every key optional
root = "var/paper"
tape = "var/paper-tape"
checkpoint_secs = 600
projection_secs = 60
stale_secs = { hyperliquid = 10 }
default_stale_secs = 30
```

## galata-markets: market data over HTTP

`galata-markets` (`crates/galata-markets`, `add-galata-markets`) is the one
door for market data: history from the tape, candles at a period, what
exists, and the live window. A client needs its token and nothing else; it
never connects to the bus. The service reads the tape and the archive
read-only, reads the bus as `markets` and publishes nothing but the shared
watchlist's entries, and links no venue transport
(`scripts/check-markets-no-transport.sh`).

**Every request but `/health` and `/v1/health` carries a client's token**, as
`Authorization: Bearer <token>`. The clients are a table in the code
(`controlboard`, `watcher`, `operator`, `risk`), each token held in the vault as
`GALATA_MARKETS_TOKEN_<CLIENT>`. No token and a token not issued are refused
alike, and the refusal names no client.

| Route | Answers | As |
|---|---|---|
| `/v1/tape/{kind}?venue&ticker&from&to` | one dataset's rows over a venue-time window | Arrow IPC |
| `/v1/candles?venue&ticker&period&from&to[&series][&format=json]` | candles at a period (`tape::bars`); with `series=mark` or `series=iv`, bars of the instrument's sampled mark or implied volatility, for instruments the venue gives no candles for | Arrow IPC, or JSON with `format=json` |
| `/v1/prices?venue&tickers[&since]` | each ticker's newest mid and mark from the market window, and its range since a moment | JSON |
| `/v1/venues` | each venue, its dexes, and its capture's latest health | JSON |
| `/v1/instruments?venue&base&contract_type&active&at` | each instrument's reference data, in the one format | JSON |
| `/v1/instruments/{venue}/{ticker}` | the same, and what the tape holds for it | JSON |
| `/v1/risk` | the book's newest risk measurement across every venue, from galata-risk (`add-risk-controls`): VaR, gross, factors, the basis breakdown, the options' gamma and vega losses and the stablecoins held (schema 2, `extend-book-risk`), and each strategy's risk (below); to the clients granted risk data | JSON |
| `/v1/risk/paper/{alias}` | a paper account's newest measurement, as `/v1/risk`'s, with its own strategies and no limits (`add-strategy-risk`); to the clients granted risk data and paper reads, and to any other the account does not exist | JSON |
| `/v1/risk/live` | the book's every measurement and limit change, resumable by `Last-Event-ID`; never a paper account's | server-sent events |
| `/v1/watchlist` | the shared watchlist: the pinned set, then every entry by when it was added (`watchlist-api`) | JSON |
| `/v1/watchlist/live` | the same as `event: snapshot`, then each `add` and `remove` | server-sent events |
| `POST /v1/watchlist` | add a perpetual (`venue`, `dex`, `ticker`) or an option (`venue`, `underlying`, `expiry`, `strike` as a string, `right`); to the clients granted watchlist writes | JSON |
| `DELETE /v1/watchlist/{venue}/{dex}/{name}` | remove an added entry; `main` is the main dex; to the clients granted watchlist writes | JSON |
| `/v1/watchlist/candidates/{venue}[?q]` | what can be added: a perpetual venue's perpetuals by dex, an options venue's underlyings | JSON |
| `/v1/watchlist/candidates/{venue}/{underlying}[/{expiry}]` | an underlying's expiries, then one expiry's strikes with the call and put listed at each | JSON |
| `/v1/health` | every service's state and findings, judged when asked; no token | JSON |
| `/health` | that it answers; no token | text |

**Each strategy's risk** (`add-strategy-risk`) rides in the same
measurement, under schema 3 and optional, so a reader that does not know it
reads the measurement as before. galata-risk sums the drill-down's `units` by
strategy name across the book's accounts, values them at the book's prices,
and weighs them under the book's own Σ: `strategies` lists each one's
`exposure_usd` by factor, `var_alone_usd` (as if it were the whole book) and
`var_share_usd` with `share_pct`, its share of the book's VaR, negative for a
hedge. The shares sum to the book's VaR; what no strategy accounts for (a fill
between two reads) is the `unattributed` row, and `diversification_usd` is
the sum of VaR alone less the book's. While any strategy cannot be measured,
no strategy's figures are stated and `strategies_unmeasured` names why.

```sh
T="Authorization: Bearer $GALATA_MARKETS_TOKEN_OPERATOR"
M=http://<the Mac's tailnet name>:<port>

# A day of BTC's funding, as Arrow IPC.
curl -sH "$T" "$M/v1/tape/funding?venue=hyperliquid&ticker=BTC&from=1795564800000000&to=1795651200000000" -o btc-funding.arrows

# BTC's 5m candles over an hour.
curl -sH "$T" "$M/v1/candles?venue=hyperliquid&ticker=BTC&period=5m&from=1795687200000000&to=1795690800000000" -o btc-5m.arrows

# A Derive option's hourly mark candles, and its implied volatility, over a day.
curl -sH "$T" "$M/v1/candles?venue=derive-xyz&ticker=BTC-20261225-60000-P&period=1h&series=mark&from=1795564800000000&to=1795651200000000&format=json"
curl -sH "$T" "$M/v1/candles?venue=derive-xyz&ticker=BTC-20261225-60000-P&period=1h&series=iv&from=1795564800000000&to=1795651200000000&format=json"

# Every venue and its capture's health.
curl -sH "$T" "$M/v1/venues"

# Every BTC instrument, across venues.
curl -sH "$T" "$M/v1/instruments?base=BTC"

# One instrument, and what is held for it.
curl -sH "$T" "$M/v1/instruments/hyperliquid/BTC"
# Every service's health, with no token.
curl -s "$M/v1/health"

# The shared watchlist; add a builder-dex perpetual and a Derive option; remove one.
curl -sH "$T" "$M/v1/watchlist"
curl -sH "$T" -H 'content-type: application/json' -X POST "$M/v1/watchlist" \
  -d '{"venue":"hyperliquid","dex":"xyz","ticker":"TSLA"}'
curl -sH "$T" -H 'content-type: application/json' -X POST "$M/v1/watchlist" \
  -d '{"venue":"derive-xyz","underlying":"BTC","expiry":"2026-12-25","strike":"60000","right":"put"}'
curl -sH "$T" -X DELETE "$M/v1/watchlist/hyperliquid/xyz/TSLA"
# What BTC's options can be added, by expiry and then strike.
curl -sH "$T" "$M/v1/watchlist/candidates/derive-xyz/BTC"
curl -sH "$T" "$M/v1/watchlist/candidates/derive-xyz/BTC/2026-12-25"
```

- **The shared watchlist** (`watchlist-api`) is the one list capture, the desk
  and the watcher follow. Its entries live in the bus's `WATCHLIST` bucket,
  and galata-markets is the bucket's only writer: its bus identity may put and
  delete a key there, and still publishes nothing else and administers no
  stream. The deployment's declared instruments are pinned: listed first,
  never written to the bucket, and a remove of one is refused (`409`).
  - **An add is decided from the bus alone**: the venue's latest listing, as
    its capture publishes it (`listings.<venue>.<part>`). Not listed,
    delisted, expired, a strike sent as a number, or a venue that takes no
    watchlist is `422`; a listing older than two of its refreshes, or none
    read, is `503`; past the venue's own subscription limit, as its capture
    reports it, is `409`. An option with no such terms is refused with the
    strikes listed on that expiry.
  - **Writing needs the grant**: `controlboard` (galata-desk) and `operator`.
    The watcher and galata-risk read it; their writes are `403`.
  - Adding an entry already watched, pinned or not, changes nothing and says
    `already_watched`; removing one that is absent changes nothing.
  - An option's row carries its underlying, strike, the venue's expiry and its
    right, and `expired` once that has passed: it stays until removed.

- **History is the tape's own columns**, prices `Decimal128(38, 18)`, oldest
  first. Each answer's Arrow schema metadata says where the tape ends,
  `galata.bound.<venue>`: the live stream continues after that position with
  nothing missing and nothing repeated.
- **Limits are refused, never cut short**, naming the limit: quotes one ticker
  at a time and a day per request, other datasets 31 days, an answer at most
  2,000,000 rows, candles at most 200,000 bars.
- **Candles** add `galata.unsourced` to the metadata, a JSON list of `[from,
  to)` spans no source covers. Each bar carries `source_interval`,
  `sources`, `sources_expected`, `complete`, `gap` and `is_final`.
- **Candles as JSON** (`format=json`) are the same bars, decimals as exact
  strings, with `bound` (where the tape ends, `null` where it holds none of
  the venue) and `unsourced` beside them. Arrow stays the default.
- **Prices now** (`/v1/prices`) come from the market window, seconds old.
  - Each ticker gets its newest `mid` (a quote's, halfway between bid and
    ask, or the venue's own on a mark) and its newest `mark`, each with
    `at_micros`.
  - Its `price` is the mid, or the mark where there is none.
  - With `since`, it also gets the `high` and `low` price since that moment,
    from every quote and mark, each with its time. A `since` older than the
    window is refused (`410`), naming the oldest moment it holds.
  - A ticker the window holds nothing of is listed under `absent`.
  - Where the window holds them, a ticker also gets its newest `book` (bid
    and ask with their sizes), the `index` and `open_interest` its newest
    mark stated, and, for an option, the venue's own `pricing`:
    `iv`, `bid_iv`, `ask_iv`, `delta`, `gamma`, `vega`, `theta`, `rho` and
    `forward`, each as printed and `null` where the venue printed none.
  - One question names at most 500 tickers: a bound on the request, not on
    what is captured.

  ```sh
  curl -sH "$T" "$M/v1/prices?venue=hyperliquid&tickers=BTC,ETH"
  ```
- **A venue's health is its capture's own report**, with the moment it was
  made; one older than a minute says `current: false`.
- **The deployment's health** (`/v1/health`, `add-service-health-monitoring`)
  is judged when asked, from each service's own latest report:
  - capture's on the bus;
  - from the status folder: each ledger's status and fold report, the
    launcher's record of each start, and `galata-watch`'s `watch.json`.

  Each service is `well`, `warning` or `down`. A finding has an identity,
  `<service>/<kind>[/<subject>]`, that stays the same while the fact holds,
  for instance:
  - `ledger:derive-xyz/held`;
  - `capture:hyperliquid/not-reporting`;
  - `flows/refused`.

  It needs no token: galata-markets is on the tailnet only, and a finding
  names service names, aliases, counts, times and reasons, never an address,
  an identifier or an amount. galata-watcher asks it every minute, and tells
  Telegram once when a finding appears and once when it clears.

  ```json
  { "at_micros": 1795790000000000, "state": "warning",
    "services": [ { "service": "ledger:derive-xyz", "state": "warning",
                    "reported_at_micros": 1795789990000000,
                    "findings": [ { "id": "ledger:derive-xyz/held", "kind": "held",
                                    "observed": "ledger:derive-xyz is held for a rate refusal until 2026-11-27 14:33:23 UTC",
                                    "expected": "no hold" } ] } ] }
  ```
- **An instrument's reference data** is its newest row, or as of `at`;
  `reference` is null where none is held yet. What is held is per dataset and,
  for candles, per source interval, computed on first asking and kept fifteen
  minutes.

### The live stream

`/v1/live?venue&tickers&kinds[&period][&after|&from]` is server-sent events:
each market event as the bus carried it, its decimals strings, for up to 50
tickers of one venue and the datasets named (every one where `kinds` is
absent).

```sh
# BTC's and ETH's quotes, live.
curl -NsH "$T" "$M/v1/live?venue=hyperliquid&tickers=BTC,ETH&kinds=quotes"

# Continue a history read: everything after its galata.bound.hyperliquid.
curl -NsH "$T" "$M/v1/live?venue=hyperliquid&tickers=BTC&kinds=quotes&after=1795640818220259"

# BTC's forming 5m bar, each time one of its minutes changes.
curl -NsH "$T" "$M/v1/live?venue=hyperliquid&tickers=BTC&kinds=candles&period=5m"
```

- **Each event's id is its position in the market window.** A client that
  reconnects with `Last-Event-ID` (as a browser's `EventSource` does by
  itself) resumes after it: nothing missed, nothing repeated. A position the
  window no longer holds is refused (`410`), naming the oldest it does: read
  the rest from history.
- **Where it starts**: after a history answer's tape bound (`after`), so the
  two hold every envelope once — refused where the window begins after the
  tape ends; from a moment in the window (`from`); or from now.
- **A hole the bus declared is filled in place.** Where capture declared that
  the bus missed a span, the stream sends, at the declaration's place, the
  record's events for that span that the window does not hold, as
  `event: fill`, with the same sequence and receipt time capture gave them;
  the last carries the declaration's id. A client resuming from before it
  receives the same fill. Where the record cannot be read in time, or the
  span is too large, the declaration itself is sent (`event: declaration`),
  naming the span to read from history.
- **Bars**: with `period`, the stream carries candles as bars (`event: bar`),
  built as `/v1/candles` builds them — the current period seeded from the
  tape, the window's updates folded in, a bar each time one changes.
- **A client that falls behind** is disconnected, with a final comment
  saying so, rather than slowing the others or dropping events silently; it
  resumes with `Last-Event-ID`, the window being its buffer.

### Account data

galata-markets serves the owner's accounts as it serves market data
(`add-markets-accounts`): what each account holds now, its history and its
live stream. They come from the ledger's projection (`[ledger] tape`,
mounted read-only) and the bus's account stream, and galata-markets changes
neither. An account is named by its venue and alias, never an address: the
projection is written by alias, and the account stream's subjects and rows
are too. The ledger's record, which holds the venues' answers with
addresses in them, is not mounted.

**Only clients granted account data are answered**: `watcher`,
`controlboard` and `operator` (`ACCOUNT_CLIENTS`, beside the clients). Any
other client's valid token is refused with `403`, which names no account.

| Route | Answers |
|---|---|
| `/v1/accounts` | each account held, by venue and alias, with its `name` (the venue's own name for it, such as a Derive subaccount's label, or `null`) and each kind's newest time |
| `/v1/accounts/{venue}/{alias}/now` | each state kind's newest set, with the time it was read |
| `/v1/accounts/{venue}/{alias}/{kind}?from&to` | one kind's rows over a venue-time window |
| `/v1/accounts/live?accounts&kinds[&after\|&from]` | server-sent events from the account stream |

```sh
T="Authorization: Bearer $GALATA_MARKETS_TOKEN_WATCHER"

# The accounts held: hyperliquid main, and each Derive subaccount by alias.
curl -sH "$T" "$M/v1/accounts"

# main's state now: positions, margin, balances, open orders, …
curl -sH "$T" "$M/v1/accounts/hyperliquid/main/now"

# owner_s3's fills over a day.
curl -sH "$T" "$M/v1/accounts/derive-xyz/owner_s3/fills?from=1795564800000000&to=1795651200000000"

# Continue that answer live, after its position.
curl -NsH "$T" "$M/v1/accounts/live?accounts=derive-xyz/owner_s3&kinds=fills&after=4211"
```

- **Rows are the projection's columns**: `venue`, `account`, `dex`, `ticker`,
  `at_micros` (the venue's time), `recv_micros` (when the ledger read it),
  then the kind's own columns. Decimals are exact strings. A row from the
  stream is built by the projection's own code, so it reads the same as one
  from the projection.
- **`now` is each state kind's newest set.** For Hyperliquid that is margin,
  positions, balances, borrowing and lending, lend health, portfolio margin,
  token margin and open orders. For Derive it is margin state, position
  state, collateral and open orders.
  - Each set comes from the stream's last message on its subject, or, where
    the stream (seven days) holds none, from the projection.
  - Each says `read_micros`, its `source` and its rows. A flat account's
    positions are an empty set at the time they were read.
  - A kind held nowhere is listed under `absent`, not answered as empty.
- **History joins at a time bound.** The projection answers up to the newest
  time it read for that account and kind (`bound_micros`), and the account
  stream answers after it.
  - A row both hold appears once, by the identity the ledger reads it by:
    for a fill, its trade id and order id.
  - The answer states the stream `position` it read to.
    `live?after=<position>` continues there, with nothing missed and nothing
    repeated.
  - Limits: 31 days and 200,000 rows, refused naming the limit, never cut
    short. Without the bus it is refused (`503`), since half an answer would
    read as the whole.
  - A state kind's history is its sets as read: every read the projection
    kept, then each set the stream carried, its rows timed by the set.
- **The live stream** follows up to 256 account and kind subjects (an
  account with no `kinds` is one). Each event is the bus's envelope, and
  its id is its position in the account stream.
  - It resumes with `Last-Event-ID` or `after`, and starts at a moment with
    `from`.
  - A position the stream no longer holds is refused (`410`), naming the
    oldest it does.
  - A client that falls behind is disconnected, as on the market stream.
- **Every account route is a read.** galata-markets holds no venue
  credential, and its bus identity may read the account stream and the
  stream's last message per subject, and publish nothing.

---

### Paper orders

The one write galata-markets makes to account data, and it reaches no venue
(`add-paper-trading`): an accepted command is published to
`paper.orders.<alias>` and answered once the broker has stored it; galata-paper
executes it ([Paper trading](#paper-trading)), and its outcome is read on the
account routes as `paper/<alias>`. **Paper reads and writes are granted
apart** (`add-strategy-risk`): `controlboard`, `operator` and `risk` read paper
accounts, and only `controlboard` and `operator` write (create, reset, place,
cancel), so galata-risk meets 403 on every write. To every other client a
paper account does not exist, in the listing, `now`, history and the live
stream alike.

```text
POST   /v1/paper/accounts                            {alias, cash}                201
POST   /v1/paper/accounts/{alias}/reset              {cash}                       202, the new epoch
POST   /v1/paper/accounts/{alias}/orders             an order, below              202
GET    /v1/paper/accounts/{alias}/orders/{order_id}  status, filled, average, updates, fills
PATCH  /v1/paper/accounts/{alias}/orders/{order_id}  {price?, size?}              202
DELETE /v1/paper/accounts/{alias}/orders/{order_id}                               202
DELETE /v1/paper/accounts/{alias}/orders             every open order             202
```

```json
{"client_order_id": "o-1", "venue": "hyperliquid", "ticker": "BTC", "side": "buy",
 "size": "0.05", "type": "limit", "limit_price": "1000", "time_in_force": "gtc",
 "reduce_only": false, "strategy": "basis-carry"}
```

- **An account is not reset under an enabled algo**
  (`add-controlroom-algos`): where an algo's record names the account and is
  enabled, the reset is refused (409), naming the algo, and the account
  stays in its epoch. Disable the algo, reset, enable it: its runner then
  starts from the new epoch's book. An account no algo names resets as
  before.
- **The order's id is its `client_order_id`**, a token: a retry names the same
  order and is placed once, and the answer says `"duplicate": true`.
- **`strategy` defaults to the venue's name** (`hyperliquid`, `derive-xyz`,
  `rh-crypto`), and is a token.
- **Amounts are decimal strings**; a JSON number is refused.
- **Checked before anything is published**, each refusal naming its rule
  (422): the venue (`hyperliquid`, `derive-xyz`, `rh-crypto`; any other, or a
  spot pair, is `unsupported`), and the venue's terms from the instrument's
  newest `instruments` message: the price grid and significant figures, the
  size step, the minimum size and the minimum value.
- **An instrument nobody watches is added to the watchlist** (as `paper`) and
  its first quote waited for, 15 s at most; none is `no_market_data`. A Derive
  perpetual is followed through one of its options.
- **Margin and cash are the engine's to judge**: an order they refuse is
  accepted here and answered `rejected`, with the reason, on its order.
- An amend or a cancel of an order that is no longer open is refused (409),
  naming its status; one never seen is 404. Not stored by the broker in 5 s:
  503, *not placed*, and a retry with the same id is safe.
- **A paper account's history answers one epoch**: the newest, or `?epoch=n`.
  The listing marks each account `paper: true|false`, and a paper account's
  `epoch`.

### Strategies

Every order belongs to a strategy, and galata-markets folds an account's
executions by it (`add-strategy-attribution`, `attribute-real-accounts`):
positions, PnL and exposure per strategy, down to each fill, for real and
paper accounts alike. **A strategy is a label, never part of execution**:
moving an order changes no fill, position or cash, only how the account's
executions are grouped here.

```text
GET    /v1/strategies/{venue}/{alias}[?epoch=n&period=p]                 every strategy, totals
GET    /v1/strategies/{venue}/{alias}/{strategy}[?epoch=n&period=p]      its instruments
GET    /v1/strategies/{venue}/{alias}/{strategy}/fills[?ticker&from&to&epoch]   newest first
GET    /v1/strategies/{venue}/{alias}/orders/{order_id}/history          each move: strategy, from, by, at
PUT    /v1/strategies/{venue}/{alias}/orders/{order_id}  {strategy}      move one order
DELETE /v1/strategies/{venue}/{alias}/orders/{order_id}                  clear its override
PUT    /v1/strategies/{venue}/{alias}/client-ids/{client_id} {strategy}  set by the id it is placed with
DELETE /v1/strategies/{venue}/{alias}/client-ids/{client_id}
PUT    /v1/strategies/{venue}/{alias}/openings/{ticker}  {strategy}      move an opening holding, whole
DELETE /v1/strategies/{venue}/{alias}/openings/{ticker}                  back under `opening`
GET    /v1/strategies/{venue}/{alias}/openings/{ticker}/history
POST   /v1/strategies/{venue}/{alias}/move    {order_ids, strategy}      move several, all or none checked
POST   /v1/strategies/{venue}/{alias}/rename  {from, to}                 move everything under `from`
```

- **An order's strategy** is its override by its venue order id, else its
  override by the client id it was placed with (Hyperliquid's `cloid`), else
  the strategy it was placed with, else its venue's name. A real order is
  placed with none, so it is its venue's until it is moved. Overrides live in
  the broker's `STRATEGIES` bucket, keeping 64 changes each, under
  `<venue>.<alias>.<order_id>`, `<venue>.<alias>.cid.<client_id>` and
  `<venue>.<alias>.opening.<ticker>` (the ticker escaped: every byte outside
  `[A-Za-z0-9_-]` as `=XX`, so `xyz:TSLA` is `xyz=3ATSLA`); only
  galata-markets writes it. Clearing returns the order to its client id's
  strategy, else the one it was placed with.
- **A client id may be set before any order carries it**, so a ticket can
  name the strategy before it sends the order, and an order whose sending
  got no answer still lands under it. It must be its venue's form:
  Hyperliquid's `0x` and 32 hex digits, any other venue's a token (422).
- **Reads** need the account grant, and for a paper account the paper grant
  (`controlboard`, `operator`). **Writes** need the strategy grant
  (`controlboard`, `operator`); any other client is refused (403) and nothing
  is stored. A strategy's name is a token, and never `orders`, `move`,
  `rename`, `openings`, `client-ids`, `opening` or `unattributed` (422).
- **A paper account** answers one epoch: the newest, or `?epoch=n`. **A real
  account** answers its whole history, from its oldest fill or funding
  payment (`history_from`); `?epoch` is refused (400).
- **A real account's opening holding** is what its fills do not explain: per
  instrument, its position now less every fill since the history began, held
  from that start under `opening`, its entry the oldest the history states
  (a position's entry price, a spot balance's entry notional over its total)
  or `entry_unknown`. A token deposited after the start is part of it. It is
  moved, and renamed, as a whole; its fill reads as order `opening:<ticker>`.
  A close of what has no known entry realises an unknown: no realised PnL or
  total is stated over it.
- **Spot** is its own instrument, `<TOKEN>/USDC`, beside the token's
  perpetual. Hyperliquid names a spot pair `@107`: it is resolved to the token
  a buy of it paid its fee in. While a pair has no buy to resolve it by, no
  spot opening is stated (`openings_unknown`, `unresolved_pairs`).
- **Periods**: `?period=24h|7d|30d|all`, `all` by default. Realised PnL, fees
  and funding are the period's, by the whole history's average cost;
  positions, entries, unrealised PnL and exposure are now's. Over a period the
  `total` is realised less fees plus funding, and
  `total_includes_unrealised` is `false`.
- **Each strategy keeps its own book per instrument**: its signed position,
  average entry, realised PnL by its own average cost, unrealised PnL at the
  mark, fees and funding. Positions, totals, fees and funding sum to the
  account's; realised and unrealised are each strategy's own split, and only
  their sum reconciles (two strategies trading against each other each open
  a position where the account books a gain).
- **Funding** on a net position is split by each strategy's signed share of
  it, the remainder of rounding to the largest, so the parts sum exactly to
  the payment; with no net position it is `unattributed`. An option's
  settlement closes each strategy's own position at the settlement price.
- **Exposure** per strategy is stated in USD by risk factor, to the cent, in
  spot, perpetual and options' delta legs and their net. Each holding is named
  by the book's own rules (galata-book, `consolidate-valuation`): a Derive
  instrument is its name's first field (`BTC-PERP` is `BTC`), its units its
  amount times its delta per contract; a HIP-3 dex is stripped; a spot token
  goes through the committed `[risk_assets]` table (an alias values `UBTC` as
  `BTC`, a stablecoin has no exposure), which galata-markets reads at start
  as galata-risk does, and refuses to start on when malformed. It is folded
  by galata-quant's `valuation`, the arithmetic the book's risk uses, so a
  holding is under the same factor here and in `/v1/risk`. Each factor also
  states the strategy's signed `units` of it, priced or not, which galata-risk
  values at its own prices for each strategy's risk (`add-strategy-risk`). A
  holding that
  cannot be valued is named under `unvalued`, with `units_known`: `false`
  when it cannot be named as units of a factor (an option with no delta),
  `true` when only its factor's price is missing, so its units are still
  stated (`fix-strategy-risk-reasons`); a mark older than a minute is
  `stale`, with no unrealised PnL or total stated.
- **Every answer** states `computed_at` and the account stream `position` it
  reflects. It is cached per account until that account's own fills, funding,
  orders or holdings, or the overrides, change.

```json
{"venue": "paper", "alias": "alpha", "epoch": 1, "history_from": null,
 "period": "all", "total_includes_unrealised": true, "computed_at": 1795981706120555,
 "position": 9, "openings_unknown": [], "unresolved_pairs": [], "strategies": [
  {"strategy": "trend", "realised": "0", "unrealised": "-0.025", "fees": "0",
   "funding": "0", "total": "-0.025", "stale": false, "unvalued": [],
   "exposure": {"BTC": {"spot": "0", "perp": "50.03", "options": "0", "net": "50.03", "units": 0.05}}}]}
```

That is 0.05 BTC bought at 1,001 under `trend`, marked at the 1,000/1,001
mid, from galata-markets' own test (`tests/strategies_live.rs`); the figures
are synthetic.

### Algos

An algo is a strategy written as code and run by the algo runner
(`galata-algo`, `add-algo-runner`), each in a container of its own. Its
logic lives outside this repository. galata-markets keeps **one record per
algo**: the strategy it places under, the account it trades on (a paper
account, or a real one galata-exec trades), its number, its scope (the
instruments it may trade), its limits, the SHA-256 of its token, and whether
it is enabled, and whether it is paused.

```text
GET    /v1/algos                                   every record, each with its status   account grant
GET    /v1/algos/{name}                            one record, with its status          account grant
GET    /v1/algos/{name}/changes                    every change, in order   account grant
GET    /v1/algos/{name}/activity[?epoch=N]         its counts, by period    account grant
PUT    /v1/algos/{name}  {strategy, venue?, alias, token_sha256, scope, limits?}
                                                   create or change         operator, while disabled
DELETE /v1/algos/{name}                                                       operator, while disabled
POST   /v1/algos/{name}/enable                                                controlboard, operator
POST   /v1/algos/{name}/disable   -> {cancelled, unacknowledged}              controlboard, operator
POST   /v1/algos/{name}/pause     -> {changed, cancelled, unacknowledged}     controlboard, operator
POST   /v1/algos/{name}/resume    -> {changed}                                controlboard, operator
PUT    /v1/algos/{name}/params  {set?, clear?} -> {params, changed}           controlboard, operator
PUT    /v1/algos/{name}/limits  {order_usd, instrument_usd, gross_usd, classes?}
                                  -> {limits, changed, cancelled}             controlboard, operator
```

- **A record starts disabled.** A strategy, a paper account and a token's
  digest each belong to one algo (409, naming the holder); the account must
  exist (422). A name is a token of at most 40 characters.
- **Its account is `{venue, alias}`** (`add-hyperliquid-algo-execution`):
  `venue` is `paper` where absent, and a record kept before accounts named a
  venue reads as `paper`. A real account must be one `[exec.<venue>]
  accounts` names (422 otherwise), and **several algos may share it**; its
  scope holds that venue's instruments alone. Answers give `venue`, `alias`
  and `account` (`<venue>/<alias>`).
- **Each record has a number**, 1 to 65535, given once and never reused,
  deleted records' included: a real order's venue client id carries it
  (`galata_wire::algo_id`), so every order and fill names its algo for good.
  Numbers and their history are read from `ALGO_CHANGES` and from
  `var/state/algos.jsonl` both, so a lost broker volume gives no number again.
- **An algo on a real account is enabled only with limits**:
  `"limits": {"order_usd": "...", "instrument_usd": "...", "gross_usd": "..."}`,
  each a positive decimal string of US dollars; enabling without all three is
  refused (409, naming the missing one).
- **Limits may differ by asset class** (`add-algo-params`). A scope entry may
  state its instrument's class (`"class": "commodities"`, a token the
  operator sets with the scope); `limits.classes` gives a class its own
  `order_usd` and `instrument_usd`, which take the place of the defaults for
  that class's instruments, at admission and in galata-exec's check before
  signing. Gross stays one figure; a refusal by a class's figure names the
  class.

  ```sh
  # Lower commodities to 300 USD a position while the algo runs.
  curl -X PUT -H "$T" -H 'Content-Type: application/json' "$M/v1/algos/a1/limits" \
    -d '{"order_usd": "100", "instrument_usd": "500", "gross_usd": "2000",
         "classes": {"commodities": {"instrument_usd": "300"}}}'
  ```

  `PUT /v1/algos/{name}/limits`, for `controlboard` and `operator`, replaces
  the record's limits whole. A class the scope does not state is refused
  (422). **While the algo is enabled, only a change that raises no figure in
  force is taken**, judged for every instrument after its class and for gross
  (a figure removed counts as raised); any other is refused (409) until the
  algo is disabled, and a real account's algo must keep all three defaults.
  A lowering cancels, in the same request, each resting order the new limits
  would refuse, as admission would judge it, and answers how many
  (`cancelled`); no position is closed, and an order that reduces one is
  still placed. Each change is kept on `ALGO_CHANGES` as `limits`.
- **An algo's scope is the instruments it may trade** (`add-algo-scope`):
  `"scope": [{"venue": "hyperliquid", "ticker": "HYPE"}, ...]`, each a venue
  that takes paper orders and galata's ticker, with `"dex"` where the venue
  has several; across venues, and possibly empty (absent is empty). An entry
  on another venue or with a ticker paper trading does not take is refused
  (422, naming it). Each entry nobody follows is added to the shared
  watchlist by the change, as a paper order's instrument is; one the
  watchlist refuses refuses the change. A narrowed scope removes nothing from
  the watchlist. The runner hands the scope to the algo, which reads its
  market data and may read others besides, and trades only within it.
- **An algo's token is known by its digest alone.** `scripts/algo-token.sh
  <name>` puts a new token in the vault as `GALATA_MARKETS_TOKEN_ALGO_<NAME>`
  and prints only its SHA-256, which the record is given. The token is
  accepted as `algo:<name>` from the moment the record holds its digest, and
  refused from the moment it does not: **adding, rotating or removing an algo
  never restarts galata-markets**, nor changes its secrets.
- **A runner says how it stands, and nothing of the book**
  (`add-controlroom-algos`). Its report, `algo-<name>.json` in the status
  folder, gives its run and phase, whether its record says enabled and
  paused, when it last heard the market, its last order's client id and
  answer, and its last failure. It is written on each change, at most every
  5 s, and every 10 s though nothing changed, so that a quiet runner and a
  stopped one read differently. An algo may declare counters of its own
  events with what it reads (`Declared::with_counters`) and add to one in
  any callback (`ctx.count`); the report gives each one's count since the
  run began, and the runner knows none by name. Adding to a counter that
  was not declared is the algo's failure; a counter's name is a galata
  token. `ctx.paused()` says whether the record is paused.
- **The reads give each algo's `status` beside its record**
  (`add-controlroom-algos`), from the runner's report and its service's
  start record in the status folder, read at most once a second:

  ```text
  "status": {
    "freshness": "fresh" | "stale" | "never",
    "follows":   "yes" | "no" | "unknown",
    "written_at_micros", "run", "phase", "enabled", "paused",
    "last_market_micros",
    "last_order":   {"client_order_id", "status"} | null,
    "last_failure": {"at_micros", "what"} | null,
    "starts": [{"at_micros", "outcome"}, ...]        the newest five
  }
  ```

  `freshness` is `stale` once the report is older than `[markets]
  algo_report_allowance_secs` (30 by default, and more than the 10 s at
  which a live runner writes one), and `never` where there is no report, in
  which case only `freshness`, `follows` and `starts` are given. `follows`
  says whether a fresh report agrees with the record on enabled and on
  paused: `no` is a switch the runner has not followed yet, `unknown` a
  report that is not fresh. A report from a runner built before pauses gives
  `"paused": null`, and `follows` is `unknown` while its record is paused.
  A status holds no size, price, cash amount or digest: only the fields
  above are served, whatever a report holds. A write's answer and a kept
  change hold the record alone.
- **What an algo did is counted, by period and by epoch**
  (`add-controlroom-algos`). `GET /v1/algos/{name}/activity` gives, for the
  last `24h`, `7d` and `30d` of its account's current epoch and for the
  `epoch` itself:

  ```text
  {"name", "account", "strategy", "epoch", "as_of_micros",
   "periods": {"24h": {"from_micros", "fills", "orders_placed",
                       "orders_refused", "counters": {"<name>": n, ...}},
               "7d": {...}, "30d": {...}, "epoch": {...}}}
  ```

  `fills` are those the strategy fold attributes to its strategy, an opening
  holding never. `orders_placed` are its placements galata-markets accepted,
  one sent again under the same client id once; `orders_refused` its
  placements and amendments refused, for whatever rule; a cancellation is
  neither, and an answer the broker's absence prevented is neither.
  `counters` are those its runner reports, under the names the algo
  declared: galata-markets samples each report every 5 s and keeps each
  increase, a new run counting on from where the last stopped, and a counter
  the algo no longer declares still given. A period never reaches before the
  epoch's start, so a reset starts every count again; `?epoch=N` gives an
  earlier epoch's `epoch` period alone. A real account has no epochs: its
  `epoch` is `null` and its `epoch` period its whole history. Every value is
  a count, a period or a time.
  **Counting begins when galata-markets first starts on a release that keeps
  it.** A period that starts before then gives `null` for its logged counts,
  never zero, with `counted_from_micros`, the time counting began; its
  `fills` are known all the same. The increases are kept in
  `var/state/algo-activity.jsonl`, appended and never rewritten.
- **An algo trades its own account under its own strategy, while enabled.**
  It may place, amend, cancel and read only its account's orders placed under
  its strategy; an omitted `strategy` is its own, and another is refused
  (403). A placement on an instrument outside its scope is refused as
  `out_of_scope` (403, naming `<venue>:<ticker>`), before its rate is
  counted, and an amendment of an order on an instrument outside it
  likewise, judged by the venue and ticker the order was placed on; a cancel
  is never refused for scope, so an empty scope can place nothing. Its "cancel every open order" cancels its own alone. It creates and
  resets no account, writes no strategy override or record, and reads no
  account, risk or registry route.
- **Disabling stops it and keeps its book**: the flag is written first, so an
  order racing it is refused, then every open order on its account under its
  strategy is cancelled, in the same request; no position is closed and no
  order placed. Every order, amendment and cancellation from a disabled algo
  is refused (403).
- **Pausing holds it to reducing its position** (`add-controlroom-algos`).
  A paused algo stays enabled and its runner keeps running, but an order of
  its own is placed only where it **reduces**: on the side opposite to its
  strategy's position in that instrument, and no larger than it. An order
  while flat, on the position's own side, or through it to the other side is
  refused as paused (403), before its rate is counted; an amendment is judged
  by the order it would leave; a cancel is never refused. The pause writes
  the flag first, then cancels each of the strategy's resting orders that
  does not reduce, in the same request, and answers how many (`cancelled`)
  and which the broker did not store (`unacknowledged`); it closes no
  position and places no order. Resuming lifts the flag and places nothing.
  Only an enabled algo is paused or resumed (409 otherwise); pausing one
  already paused, or resuming one that is not, changes nothing and answers
  `"changed": false`. Disabling clears the pause, so an algo enabled again
  starts unpaused. A record kept before pauses existed reads as not paused.
  **Each order is judged alone**: two resting sells of a long position's
  whole size both count as reducing, though together they would turn it
  short. On a paper account the position is the strategy fold's, read only
  while the algo is paused; on a real one it is the strategy window's.
- **An algo's params are values on its record** (`add-algo-params`). The
  algo declares what it can be tuned by; its runner reports the declaration
  and the values it runs with, and galata-markets serves them under
  `status.params`: `reported` (`yes`, `predates` for a runner built before
  params, `never`), `declared`, `in_use`, and `unfit`, each stored value the
  newest declaration does not take (a param it no longer declares, a value
  outside its range), which the algo does not use: it runs with the default.
  The newest declaration of each algo is kept in
  `var/state/algo-params-declared.json`, so a change is checked while the
  runner is down.

  ```sh
  # Lower one class's budget and stop_levels, and clear widen back to its default.
  curl -X PUT -H "$T" -H 'Content-Type: application/json' "$M/v1/algos/a1/params" \
    -d '{"set": {"budget": {"commodities": "120"}, "stop_levels": 2},
         "clear": [{"name": "widen"}]}'
  ```

  `set` takes a value per param, or, for a param set per class or per
  instrument, an object of values by class (one the scope states) or by
  instrument (`<venue>:<ticker>`), merged into what is stored; `clear` takes
  `{name, key?}`. A param the declaration does not hold, a value of the
  wrong kind or outside its range, or a key that is no class or instrument of
  the scope is refused (422), naming the param; a change before the runner has
  ever reported is refused (409). **While the algo is enabled, a change is
  taken only if every value it moves moves the safer way**, as the param
  declares (`riskier`: `higher`, `lower`; a param of `neither` direction
  counts every move as riskier), clearing judged as a move to the default;
  any other is refused (409, naming the value) until the algo is disabled.
  A live param reaches the algo in its next callback, one taken at start at
  its next enable. Each change is kept on `ALGO_CHANGES` as `params`, with the
  record before and after. The operator's `PUT /v1/algos/{name}` keeps the
  params a record holds.
- **Its rate is limited**: `[markets] algo_orders_per_minute` placements and
  amendments in a rolling minute, 60 by default; one more is refused as
  `rate_limited` (429). Cancels are never counted, and one algo never slows
  another.
- **Every change is kept** on the broker's `ALGO_CHANGES` stream, never
  expired, with the record before and after it, the client that made it, its
  time, and on a disable or a pause how many orders it cancelled. No answer and no change
  carries the digest. The records themselves are the `ALGOS` bucket; only
  galata-markets writes either.

### Real algo orders

An algo whose record names a real account (`add-hyperliquid-algo-execution`)
places through these routes, and only on its own record's account, while
enabled; every other client is refused (403). A command that passes is
published to `exec.orders.<venue>.<alias>`, which only galata-exec reads,
and answered `202` once the broker stored it; what became of it arrives on
the strategy window (`strategies.<venue>.<alias>.<strategy>.>`).

```text
POST   /v1/exec/{venue}/{alias}/orders                     {client_order_id, ticker, dex?, side, size, price,
                                                            time_in_force? (gtc|ioc|alo), reduce_only?}
PATCH  /v1/exec/{venue}/{alias}/orders/{client_order_id}   {price, size}
DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}
DELETE /v1/exec/{venue}/{alias}/orders                     every open order of its strategy
POST   /v1/exec/{venue}/{alias}/halt | resume              operator
```

- **The client id is derived**: the runner's `<name>-<run>-<seq>` and the
  algo's number make the venue's `cloid` (`galata_wire::algo_id`).
- **Checked before it is published, and again by galata-exec before it is
  signed** (`galata_wire::exec::checks`): the record's three limits;
  reduce-only against the strategy's own position, never sent to the venue;
  no order crossing another strategy's resting order on the account (post-only
  excepted); and no new order on a coin whose strategies do not sum to the
  venue's position, while the ledger's stream is down or its fills lost,
  before galata-exec has rebuilt the window, or while galata-exec's heartbeat
  is stale. Cancels pass all of these. A refusal is `409`, naming the check.
- **A halt** cancels every open order on the account and takes nothing but
  cancels until resumed; it survives restarts. **Disabling** an algo on a real
  account cancels its strategy's orders through galata-exec.

### galata-exec: real orders on a sub-account

galata-exec is **the one process that holds a venue trading key**
(`add-hyperliquid-algo-execution`). It reads only `exec.orders.<venue>.<alias>`,
which galata-markets alone publishes, and signs only orders, amendments,
cancels and the venue's cancel deadline, always naming a sub-account
(`vaultAddress`): it cannot act on the master, move funds or change leverage.
Its guard, `galata-exec-guard`, signs with an API wallet of its own and only
cancels: while galata-exec's heartbeat is more than `heartbeat_stale_secs`
old, it cancels every open order on the accounts.

```text
algo runners --> galata-markets (checks) --exec.orders--> galata-exec (checks again, signs)
                                                              |  vaultAddress = the sub-account
ledger's account window --> galata-exec --strategies.<v>.<a>.<s>.*--> runners, galata-markets
galata-exec-guard: heartbeat stale --> cancel every open order on the sub-account
```

**Setting it up, once** (on the venue, with the master's own key):

1. A sub-account of the master the ledger declares. The ledger binds it at its
   next discovery as `<master>_s<n>`; nothing is configured by address.
   Keep it for algos alone: a hand order on it is a fill no algo placed, and
   stops new orders on its coin until undone.
2. Two API wallets approved by the master, one for galata-exec and one for
   the guard, each used by nothing else (nonces are per signer), each valid
   up to 180 days. Each key into the vault, typed:
   `gv set GALATA_EXEC_HL_AGENT_KEY --env galata-datawatch/mainnet`, and the
   guard's likewise.
3. Fund the sub-account by hand. galata-exec never moves funds. A unified
   account holds its USDC as a spot balance; galata-exec reads margin there.

**Configuration**, in the machine's overlay only:

```toml
[exec.hyperliquid]
network = "mainnet"
allow_mainnet = true           # mainnet is refused without it
master = "main"                # the ledger's declared master
accounts = ["main_s1"]         # sub-accounts alone; never the master
agent_key_var = "GALATA_EXEC_HL_AGENT_KEY"
guard_key_var = "GALATA_EXEC_GUARD_HL_AGENT_KEY"
exec_share = 0.25              # capture's walk_share + ledger_share + this <= 1
# agent_key_warn_days = 14, heartbeat_stale_secs = 20, action_cap_share = 0.9
```

Then the two lines in `var/containers.conf`, their tokens
(`scripts/mint-service-tokens.sh exec-hyperliquid exec-guard-hyperliquid`),
and `scripts/install-services.sh exec:hyperliquid exec-guard:hyperliquid`.

**At each start** galata-exec refuses, naming why, an unbound or vanished
sub-account, the master, an API wallet the master has not approved or that
has expired, and mainnet without its switch. It then cancels every order an
earlier run left, rebuilds each strategy's window from the venue's own fill
history (an account past the 10,000 fills the venue keeps is left unbuilt and
takes no new order), and asks for the venue's cancel deadline: refused until
the sub-account has traded $1M (`design/measured.md`, 2026-12-02), and set,
renewed every 20 s, from when the venue accepts it.

**What protects resting orders when it stops**: its start cancel, the guard,
and the venue deadline once allowed. **A Mac that is off is covered by none**
until the venue deadline is in place: cancel from the venue's own interface,
and keep per-algo limits small until then.

**Halting and rolling back**: `POST /v1/exec/hyperliquid/<alias>/halt`
(operator) cancels every algo order on the account and takes nothing new but
cancels, across restarts, until `/resume`. To roll back: halt, disable the
algos, uninstall `exec:hyperliquid` (the guard cancels anything left), and
move the algos' records back to paper. Nothing in the ledger, the strategy
drill-down or paper trading depends on galata-exec running.

**Stopping galata-exec is `scripts/install-services.sh --uninstall
exec:hyperliquid`, never `launchctl bootout` alone.** Unloading an agent does
not stop its container: on 2026-12-03 a booted-out galata-exec went on
running, and holding its key, until its container was stopped by hand.
`--uninstall` stops the container with the agent; `--status` lists any
container still running under a service's name with no agent (TWIN).

**Small size first.** A new algo on a real account starts with limits sized to
lose little, and post-only orders, until a week of clean reconciliation,
no mismatched coin and no hand fill, says the account is what galata says it is.
### The state folder

galata-markets keeps **every change to the buckets it alone writes** (`ALGOS`,
`STRATEGIES`, `WATCHLIST`, and `EXEC`, the execution halts) in `var/state`, one JSON line per change, written
and synced **before** the bucket and before the client is answered
(`add-state-backup`). A change it cannot record is refused, and the bucket is
left as it was.

```text
var/state/algos.jsonl        each algo record's changes, never its token's digest
var/state/strategies.jsonl   each strategy override set or cleared
var/state/watchlist.jsonl    each watchlist entry added or removed
var/state/exec.jsonl         each execution account halted or resumed
var/state/algo-activity.jsonl   each algo's orders placed and refused, and its counters' increases
```

- **Owner-only, and never created**: `mkdir -m 700 var/state` before
  galata-markets' first start on a release that keeps it; a folder that is
  missing, or that others can read, refuses the start. `[markets] state`
  names another folder; the container is given `var/state`.
- **At each start**: files with no line are seeded from the buckets (each line
  marked `seeded`); buckets all empty while the files hold lines are rebuilt
  from them; a key the two disagree on is a health finding, and neither copy
  is overwritten.
- **After a rebuild no algo token is accepted**: the digest is never written,
  so each algo's token is replaced (`scripts/algo-token.sh <name>`, then its
  record's `token_sha256`), as the health finding says.
- A line with `aborted` names a change the bucket then refused; a rebuild
  leaves both out.

### Backups

What cannot be fetched again is kept on the backup host, a NAS on the
tailnet (`add-state-backup`; its setup is `deploy/nas/README.md`):

| What | Where | When |
|---|---|---|
| the ledger record, the paper journal, `var/state`, this machine's configuration | restic repository `galata-records` | hourly at :05 |
| the capture archive | restic repository `galata-market` | hourly at :35 |
| galata-research's reference store, where `var/backup.toml` names it | `galata-market`, tagged `reference` | daily at 04:50 |
| every change to `ALGOS`, `STRATEGIES`, `WATCHLIST`, `EXEC` and `ALGO_CHANGES` | the NAS's `state/` folder, by galata-backup | within a minute |
| a restore of both repositories, used | `var/status/restore-test.json` | Sundays at 03:10 |

- **Encrypted here, append-only there.** restic encrypts on this Mac; the
  NAS's rest-server takes new snapshots and refuses every delete from here.
  Nothing is pruned: each report states its repository's size.
- **Never backed up**: a tape (rebuilt from the archive), the logs, a token,
  `broker.env`.
- **Setup on this Mac**, once the NAS is up: `var/backup.toml` names its
  rest-server (`rest = "http://<nas>:8100"`, and `reference = "<path>"` for
  the reference store); `gv set` the repositories' password
  (`GALATA_BACKUP_RESTIC_PASSWORD`) and the two rest-server logins
  (`GALATA_BACKUP_REST_RECORDS`, `GALATA_BACKUP_REST_MARKET`); **write the
  repositories' password into the recovery kit**, because without it no backup
  can be read; then `scripts/build-images.sh backup-job`,
  `scripts/mint-service-tokens.sh`, and `scripts/install-services.sh
  backup:records backup:market backup:restore-test`.
- **Watched by health**: `backup:<repo>/stale` (no success within twice the
  cadence plus an hour), `backup:copy/behind/<stream>` (a change unacknowledged
  for ten minutes, once the NAS has read at all: until then it is not deployed) and `backup:restore-test/failed` or `/stale`.
- **An archive run that a compaction overlapped fails**, naming it, and the
  next hour's run is the retry: a lock is not seen across containers, so the
  run compares the archive's files before and after instead.

#### Restoring this Mac from the backup host

On a Mac with this checkout, its images built (`scripts/build-images.sh
backup-job`), the tailnet up, and **every galata service stopped**
(`scripts/install-services.sh --uninstall <each>`):

1. **The records.** The repositories' password is in the vault or the recovery
   kit; the `records` login in the vault. Typed, never on a command line:

   ```sh
   read -rs -p 'repository password: ' P; echo
   read -rs -p 'records login: ' R; echo
   mkdir -p var/restore
   printf 'RESTIC_PASSWORD=%s\nRESTIC_REST_PASSWORD=%s\n' "$P" "$R" | \
     container run --rm -i --cpus 2 --memory 2G \
       -e RESTIC_REPOSITORY=rest:http://<nas>:8100/galata-records \
       -e RESTIC_REST_USERNAME=records -v "$PWD/var/restore:/restore" \
       galata-backup-job:latest \
       with-secrets RESTIC_PASSWORD RESTIC_REST_PASSWORD -- \
       restic restore latest --tag records --target /restore
   unset P R
   ```

   The snapshot's paths are the job's own (`/app/var/...`), so the restored
   tree is `var/restore/app/var/`. Move each folder into place, never over a
   folder that holds anything:

   ```sh
   for d in ledger paper state; do
     [ -e "var/$d" ] && { echo "var/$d exists: move it aside first"; break; }
     mv "var/restore/app/var/$d" "var/$d"
   done
   chmod 700 var/state
   ```

   Then the configuration files the snapshot holds
   (`datawatch.overlay.toml`, `containers.conf`, `algos.image`,
   `backup.toml`, `reference.local.toml`), each where it is missing.
2. **The archive**, the same way from `galata-market` with the `market`
   login and `--tag market` (all of it: hundreds of GB take hours), into
   `var/restore-market`, then `mv var/restore-market/app/var/archive
   var/archive`. The tape is rebuilt from it by the jobs lane
   (`rebuild-one-day`, or `galata-tape-rebuild <venue> <from> <to>`).
3. **The broker.** Start `nats` on an empty volume, then `markets`: it
   rebuilds `ALGOS`, `STRATEGIES`, `WATCHLIST` and `EXEC` from `var/state` and says
   so (`markets/state-rebuilt`). **Replace every algo's token**
   (`scripts/algo-token.sh <name>`): no token's digest is backed up.
4. **The last hour.** The hourly snapshot can be up to an hour behind; the
   NAS's `state/kv_*.jsonl` holds every change since, each with its time.
   Compare its newest lines with `var/state`'s, and make any change it holds
   that `var/state` lacks again through galata-markets.
5. `rm -rf var/restore var/restore-market`, then install the services again.

### Signals

The newest computed signals, for any client with a token (`signal-access`,
`add-algo-runner`): the tape's `kind=signals` rows, never connecting to the
bus or reading the tape itself.

```text
GET    /v1/signals/latest?signal=varcov&horizon=1d[&measure=correlation][&ticker=BTC][&h=1]
```

```sh
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://<tailnet>:8780/v1/signals/latest?signal=realvol&horizon=1d&ticker=SOL"
# the next hour's jump probability, BTC and ETH
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://<tailnet>:8780/v1/signals/latest?signal=jump_risk&horizon=1h&h=1"
# each asset class's state: -1, 0 or +1 (crypto, equities, commodities, bonds, usd)
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://<tailnet>:8780/v1/signals/latest?signal=macro&horizon=3h&measure=state"
```

- **One row per measure, instrument or pair, and step ahead `h`**: the
  greatest `asof`, then, for a close computed more than once, the latest
  `computed_micros`. Each row gives `value`, or `null` and `absent` saying
  why, with `h`, `target_micros`, `asof_micros`, `computed_micros`, `model`,
  `run_id` and `params` (the calculator's JSON, parsed; for `jump_risk` the
  hour's event kinds). A multi-step forecast answers one row per `h`; `h=`
  asks for one. A signal that stops writing some `h` leaves its last rows
  answerable until they leave the lookback. A signal and horizon with no row
  in the lookback is 404, naming them.
- **Answered from memory.** galata-markets folds the lookback
  (`[markets] signals_lookback_days`, 7) once at its start, then every
  `signals_refresh_secs` (30) reads only the segments computed since, by their
  names. A newly committed run is answered within one refresh; a poll reads no
  file, however many clients poll.

## Operations

### Configuration and secrets

In production, [galata-vault](https://github.com/sercanatalik/galata-vault) is
the single source of configuration and secrets. The unpublished
`galata-datawatch-vault` binary fetches the configuration document once at
boot and passes it to the same validator the file binary uses. If the
configuration names a broker password, it fetches that secret once too. The
capture loop never holds the vault or the credential.

```sh
# Install the published galata-vault client, 0.5.0 or later, into ~/.cargo/bin.
curl --proto '=https' --tlsv1.2 -LsSf \
  https://github.com/sercanatalik/galata-vault/releases/latest/download/gv-installer.sh | sh

# Provision a project and environment. Keep the recovery kit gv init writes.
# For a trial, against a vault of your own (`gv-server local`, from its own
# installer). The deployment's is the hosted vault: see "Running as services".
gv init galata-datawatch --server http://127.0.0.1:8750
gv env add galata-datawatch/mainnet
gv config set datawatch --format toml --env galata-datawatch/mainnet < config/datawatch.toml
```

The binary opens the vault through the SDK's environment contract: set
`GV_SERVER`, then exactly one of `GV_TOKEN` or `GV_TOKEN_FILE`. A token file
must be mode `0600` or `0400`. Mint the smallest token the document needs:

```sh
# No [broker] block: configuration documents only.
gv token mint --scope config --env galata-datawatch/mainnet

# With [broker]: the document, plus only the named broker secret.
printf %s "$BROKER_PASSWORD" | \
  gv set GALATA_DATAWATCH_PASSWORD --env galata-datawatch/mainnet
gv token mint --scope read --only GALATA_DATAWATCH_PASSWORD \
  --env galata-datawatch/mainnet
```

`password_var` names an environment variable for the file binary, and a vault
secret for the vault binary. Use a child vault when credentials must be
cryptographically isolated between instances or venues. An allow-list is
server policy, not a second encryption boundary.

The broker secret is kept out of the capture process's environment. The
generated NATS authorization file still reads it from the NATS server's
environment.

**Archiving never waits for the broker.** Capture archives from its start
whether the broker answers or not, and what it does about the broker
depends on how the broker answers:

- **No answer at the start** (down, or a tailnet name that does not resolve
  while the tailnet is down): capture says so once and keeps asking in the
  background, after 1, 2, 4 … seconds and never more than a minute apart. It
  publishes once the broker answers, with no restart. Events produced
  meanwhile wait in the `queue`-sized channel and are dropped and counted in
  the status's `sink_dropped` once it is full.
- **An answer that refuses the identity**: a misconfiguration that will not fix
  itself. Capture does not start, or, if the refusal comes on a later attempt,
  flushes and stops, exiting non-zero with the identity and the password's
  variable named.
- **A connection that drops after it was made** is reconnected by the client,
  with capture archiving throughout.

### Scheduled maintenance

Capture writes the archive, and four one-shot tools maintain it. **The tape
exists only when `galata-tape-rebuild` runs**, so it needs a schedule. The
schedule is `py/`: a [cereyan](https://github.com/sercanatalik/cereyan) lane
whose flows only call the release binaries as subprocesses.

| Flow | Runs | When (UTC) |
|---|---|---|
| `compact-the-archive` | `galata-compact --closed-hours` | hourly at :20 |
| `project-the-recent-days` | `galata-tape-rebuild --replace`, the last 3 closed days and today so far, per declared venue | hourly at :40 |
| `report-what-retention-would-expire` | `galata-retain`, report only | Sundays 01:30 |
| `judge-the-record` | `galata-watch`, which writes its report to `var/status/watch.json` | hourly at :05 |
| `rebuild-one-day` | `galata-tape-rebuild --replace <venue> <date>` | on demand, for backfills |
| `derive-the-covariance` | `galata-quant-signals varcov`: the EWMA covariance, computed and committed in Rust | :15 and :45 |
| `derive-the-signals` | `galata-signals carry`, `jumps`, `liquidity`, `basis`, `flow`, `moments`, `cascade`, `leadlag`, `activity`, `realvol`, `macro` and `jump_risk`, each then `galata-signals-commit` when it wrote rows; not `varcov`, whose writer is `derive-the-covariance`, nor `backtest`, which reads `varcov`'s horizons | :15 and :45 |

**The record's judge reports where its report can be read.** On every run,
`galata-watch` writes `watch.json` to the status folder:
- when it judged and how many partitions it checked;
- each finding as observed, expected and where;
- a run with nothing to check, and one that could not judge, each stated as
  a finding.

The deployment's health reads that report. The lane's own run store keeps
only its exit.

As a service, the lane runs in its container (Services in containers, below).
By hand, for development:

```sh
cargo build --release              # add --features rh-chain if it is declared
uv sync --project py
uv sync --project py/signals       # the signal calculator's own environment
cd py && CEREYAN_HOME=~/.cereyan-galata uv run cereyan serve . --no-open
```

- **The EWMA covariance is computed in Rust** (`add-galata-quant`).
  `galata-quant-signals varcov` (crate `galata-signals`, not published) reads
  the tape's candles, computes the EWMA horizons declared in
  `py/signals/signals.toml` (30m from 1m bars, 1d and 1w from 1d) with
  galata-quant, and commits the rows itself, field for field as `py/signals`
  wrote them (held to it on the record, `design/measured.md`). galata-quant is
  the one implementation of proven arithmetic: galata-research's
  `gr.models.corr` calls the same code through its Python bindings. It is the
  covariance's one writer: `derive-the-signals` runs no `varcov`. The
  fitted horizons (5m, 1h, 4h) follow in galata-quant's next slice. A
  horizon may declare its `instruments` (30m covers seven liquid markets);
  a close where one of them has no return is written absent, naming it.
- **Signals are computed outside the lane and committed by Rust.**
  `py/signals` holds the calculators (numpy, arch and galata-research, pinned
  by commit), in an environment of their own: cereyan runs every engine under
  one interpreter, and the lane's carries none of them. `galata-signals varcov`
  writes one run's rows as an Arrow IPC file. `galata-signals-commit` refuses
  it unless it is the signals schema exactly, then writes `kind=signals`
  through `galata_datawatch::signals`. Each horizon's model is declared in
  `py/signals/signals.toml`. A row is appended only when a bar of its width
  has closed, so a figure is stale when `now > asof + width + 30 min`.
  The same run writes `beta` (to BTC), `absorption`, `surprise` (the last bar
  against the Σ forecast before it) and `turbulence`, all from the same fit.
  `galata-signals carry` then writes each instrument's funding carry every
  hour: settled trailing means, excess over the dex baseline, and the live
  rate as a nowcast. It says when settlements have stopped.
  `galata-signals jumps` flags each instrument's 5m jumps (Lee–Mykland) and
  states the last day's jump share (Huang–Tauchen) and jump intensity.
  `galata-signals jump_risk` forecasts, for BTC and ETH, the probability of a
  jump in each of the next 72 hours (`h` = 1..72): `p_jump_clock` from the
  clock alone (New York's release slots, the US cash open and close, Globex's
  weekly open and close, 00:00/08:00/16:00 UTC) and `p_jump` with the sourced
  CPI, jobs and FOMC releases. Each row's `params` names the hour's events, so
  the 72 hours read as a calendar of no-trade zones. It is galata-research's
  registered forecast (`planning/preregistered/jump-risk.md`), declared only
  as its verdict allowed: no size, no state term, no xyz perp. The target is a
  jump on Binance's 5m bars; the level runs about 25% high on BTC. Fitted
  monthly from galata-research's reference store, which the signals job is
  given; with the event calendar older than 7 days, `p_jump` is absent and
  says so.
  `galata-signals liquidity` measures each hour's time-weighted quoted spread
  and touch depth, the effective spread and 5 s impact, and Amihud.
  `galata-signals basis` measures each hour's premium over the oracle
  (time-weighted), mark against oracle and the open interest's change. For
  an `xyz` perp it also stores the hour's share in the CME Globex session:
  outside it trade.xyz's oracle follows the venue's own book, so the premium's
  z is taken only for an hour wholly in session, against others that were.
  `galata-signals flow` measures who pushed the price: order-flow imbalance
  at the top of the book and its fit to the 10-s returns, the trade and queue
  imbalances. `galata-signals moments` gives each day's realized skewness and
  kurtosis from 5-minute returns, and their 7-day means; an `xyz` perp's
  from the returns wholly in its Globex session, without the reopening jump.
  `galata-signals cascade` infers each hour's forced closures from open interest falling
  with the price, an upper bound, since the venue flags no liquidation publicly.
  `galata-signals realvol` forecasts each instrument's volatility tomorrow and
  over the next week by HARQ on its daily realized variance from hourly bars,
  and stores the forecast's own out-of-sample loss beside yesterday's RV's and
  the 30-day mean's.
  `galata-signals macro` states each declared asset class (crypto, equities,
  commodities, bonds, usd) as negative, neutral or positive at each
  three-hour close in UTC (`add-macro-signal`), written by the :45 run after
  it. A class's change is the weighted log change of its markets' oracle
  prices over 3 and 24 hours, a dollars-per-unit quote inverted so `usd` reads
  as the dollar's strength. `bonds` is in basis points of yield, +1 being
  yields up and -1 yields down (bond prices up): a yield's change is its
  difference, and TLT's price change is inverted and scaled by its duration;
  `score = 0.7 × r24/θ24 + 0.3 × r3/θ3` and the state leaves 0 at ±1
  (`[macro.3h]` in `signals.toml`: 1% a day, 0.5% for `usd`, 2.8 bp for `bonds`, so that a day's move of 4 bp alone leaves neutral). A class with a
  market that has no oracle print at one of the three times is absent,
  naming it. Its markets off the main dex are pinned in `config/datawatch.toml`.
  `galata-signals leadlag` measures whether BTC's mid moves before each other
  instrument's (shifted Hayashi–Yoshida, to ±30 s). `galata-signals activity`
  judges each hour's trading against the same hour on the same kind of day.
  Each fitted horizon also states each instrument's next-bar VaR and ES
  (`tail`, filtered historical simulation), and `galata-signals backtest`
  judges those daily against the bars they forecast.
  The fitted horizons (5m, 1h, 4h) declare constant correlation (CCC), the
  operator's choice, with the evidence in `signals.toml`. Each also writes
  `constancy`, Engle and Sheppard's test that its correlation has stayed
  constant over the last 30 days: a small p is CCC failing. `galata-watch` flags two consecutive windows below
  `[watch] max_constancy_p` as a correlation regime flag. `monitor` is the
  sequential alternative, Wied and Galeano's monitor over calendar epochs,
  whose false-alarm chance is bounded per epoch. `galata-watch` reports its alarm, with the pair and the date of the change,
  when `[watch] monitor_alarms = true`. A fitted horizon
  also stores `correlation_target`, the R̄ its model reverts to (under CCC,
  its correlation), and `galata-watch` reconciles it against `derive`'s equal-weight ρ over
  the same window when `[watch] max_correlation_target_gap` is declared: a
  Python defect shows up against Rust.

- **Repairing a period stored short.** `galata-signals <signal> --asof
  <period end> --redo` computes that period again from the tape and hands it
  to `galata-signals-commit`, which appends it beside the short row. The hours
  stored before `wait-for-the-tape` and `hold-the-tape`:

  ```sh
  # from the repository's root, with the deployment's configuration
  export GALATA_CONFIG="$(scripts/compose-config.sh)"
  redo() {  # <signal> <period end>
    uv run --project py/signals galata-signals "$1" --var var --out var/signals-staging/redo.arrow --asof "$2" --redo \
      && target/release/galata-signals-commit var/signals-staging/redo.arrow
  }
  for h in 19 20 21 22 23; do for s in liquidity basis flow carry; do redo $s 2026-09-28T$h:00Z; done; done
  for s in liquidity basis flow carry cascade; do redo $s 2026-09-29T00:00Z; done
  ```

- **The lane has its own cereyan home.** `~/.cereyan` is shared with every
  other cereyan project on the machine, and a server started there would
  schedule their flows too.
- **One configuration per deployment, composed at every start.** Every
  service reads `var/datawatch.local.toml`, which is generated: the committed
  `config/datawatch.toml` followed by this machine's
  `var/datawatch.overlay.toml`, which holds only its `[broker]` and `[ledger]`
  tables (names, never values). So a committed change reaches each service at
  its next start, with nothing copied by hand. The overlay adds tables and
  never changes a committed one: a table in both is refused by name. Edit the
  committed file or the overlay, never the generated document; a hand edit
  to it refuses the next start rather than being lost. With no overlay,
  services read the committed file. `scripts/compose-config.sh` composes it
  by hand (`--check`, `--vet`), and `--migrate` turns a hand-kept local
  document into an overlay once, only if the result reads exactly as it did
  (`compose-deployment-config`).
- **Build the features your venues need.** A binary that cannot speak a
  declared venue rejects the whole configuration, and every scheduled job
  fails with the venue's name until the build matches.

Several things are ruled out by construction, and
`scripts/check-python-flows.sh` enforces them over the lane's import graph:

- **No credentials are passed.** A job's environment is built from scratch
  (`GALATA_CONFIG`, `PATH`, `RUST_LOG`, `NO_COLOR`). The rebuild uses
  `AdapterConfig::for_replay`, which withholds keyed providers, so a keyed
  chain venue can be projected every night without a key in reach.
- **Nothing deletes.** `galata-retain --delete` is not a flow, because
  cereyan's MCP `run_flow` can start any registered flow.
- **The scheduler holds no state that matters.** The projection takes a fixed
  window, not a cursor, so deleting cereyan's store changes nothing.

### Running as services

On macOS the deployment runs as launchd agents (`com.galata.*`). They are
rendered from one tracked template and restarted whenever they exit.

| Service | Listens on | Reads |
|---|---|---|
| `nats` | `127.0.0.1:4222` | every broker identity's password |
| `capture:<venue>` | outbound only | its venue's configuration and credentials |
| `flows` (cereyan) | `127.0.0.1:4200` | nothing |
| `markets` | this Mac's tailnet name, port 8780 | the `markets` broker password and its clients' tokens |
| `risk` | nothing (it calls out) | the `risk` broker password and its galata-markets token |

```sh
cargo build --release --workspace --bins           # every binary, never one: the lane runs them in place
scripts/install-services.sh                        # nats, capture:hyperliquid, flows, markets
scripts/install-services.sh capture:rh-chain       # add a venue
scripts/install-services.sh --uninstall flows      # remove one
scripts/install-services.sh --status               # every com.galata.* agent, whether it would restart, twins, token expiry, stale builds
scripts/run-service.sh --check markets             # a start's preconditions, token included; starts nothing
scripts/vet-config.sh new.toml                   # would every deployed binary accept this document? ask first
```

The vault is not one of these services. Secrets come from the hosted vault,
which [galata-vault](https://github.com/sercanatalik/galata-vault) runs in a
container of its own (`deploy/apple-container`), on this Mac's loopback at
`127.0.0.1:8750` and on the tailnet. `--uninstall vault` removes the agent
of the vault this deployment once ran itself.

First-time setup on a new machine, once the hosted vault answers:

```sh
cp config/secrets.env.example var/broker.env && chmod 600 var/broker.env   # then give each name a value
scripts/provision-vault.sh <vault address>   # project galata-datawatch, env .../prod, every secret var/broker.env gives a value
scripts/required-secrets.sh --missing        # the names the project still lacks; none, before a service is installed
scripts/mint-service-tokens.sh               # var/tokens/<service>.gvt, mode 0600, valid 365 days
scripts/carry-secrets.sh --from … --to … NAME …   # what lives nowhere but another vault: a ledger's addresses and fingerprint key
```

- **Each service reads only its own secrets**, through a token minted for it
  alone: `run-service.sh` execs `gv run --only NAME -- <command>` with that
  token's file. No secret goes into a plist, since launchd leaves plists
  readable by every user.
- **`gv` must be 0.5.0 or later, and the scripts refuse an older one.**
  Before 0.5.0, `gv` ignored a token file and read through the owner key,
  which this machine holds, so `gv run` gave any service every secret. From
  0.5.0 it uses the token or refuses, and refuses a name outside the token's
  allow-list rather than starting the command without it.
- **The vault's client is the installed release.** The scripts run `gv` from
  `~/.cargo/bin`, where its installer puts it; set `GALATA_VAULT_BIN` to use
  another directory. No galata-vault checkout is needed, and these scripts
  start no vault server.
- **A vault that does not answer is not a refused token.** A service does
  not start without its secrets, and its log says which of the two it was:
  start the vault, or re-mint the token.
- **The recovery kit** is written to `var/galata-datawatch-recovery.gvkit`.
  It is the only way to recover the project, so move it to offline storage
  and delete that copy.
- **Tokens expire** after 365 days, the server's maximum. `--status` shows
  each one's date and days left. Inside 30 days it reads `WARN`, and every
  start of that service logs a warning (`galata-token-expiry` asks
  directly). Re-run `mint-service-tokens.sh` and reinstall the services
  before then. A re-mint revokes the tokens it replaces, by the ids kept in
  `var/tokens/<service>.id`.
- **A deploy rebuilds every binary.** The lane and the services run
  `target/release` in place, so a binary nobody rebuilt keeps running the old
  code. Rebuilding only `galata-compact` for a fix left `galata-watch` judging
  by the old rule, and every hourly judge failed on the pages the fix kept.
  `--status`'s BUILD section names each binary built before a commit to its
  sources, and names that commit.
- **Stopping is clean.** Capture treats SIGTERM as a shutdown: it flushes,
  and the next start records the outage as `downtime`, not a crash.
  Installing a service twice replaces it, and a hand-started copy is stopped
  first, because two captures of one venue would be two writers to one
  archive.

Logs are written to `var/logs/<service>.log`.

### Services in containers

Every service runs in a container of its own, under Apple's
[`container`](https://github.com/apple/container) (1.7 or later, started
once by hand so it can install its kernel). Its line in
`var/containers.conf` states its CPUs and memory. A service with no line does
not start, and the refusal names the service and the missing limit: there is
no native start to fall back to. The one native service, galata-tower, was
retired on 2026-11-28.

```sh
scripts/build-images.sh                                  # galata-datawatch, galata-nats, galata-flows
cp config/containers.conf.example var/containers.conf    # then check each service's CPUs and memory
scripts/run-service.sh --check capture hyperliquid       # the whole line it would start; starts nothing
scripts/install-services.sh capture:hyperliquid          # restart it, now in its container
scripts/install-services.sh --status                     # CONTAINER: state, image, the tree it was built from, limits
```

| Service | Image | Is given | Reached at |
|---|---|---|---|
| `capture:<venue>` | `galata-datawatch` | the archive and the status folder | nowhere |
| `ledger:<venue>` | `galata-datawatch` | its record, its projection and the status folder | nowhere |
| `nats` | `galata-nats` | its server configuration, the generated authorization file and a volume of its own | this Mac's tailnet name, port 4222 |
| `flows` | `galata-flows` | the archive, the tape, the status folder (the record judge's report), galata-research's reference store and the signals' state (`var/signals-state`), and a volume of its own; the operator's bls.gov contact beside its copied configuration | nowhere |
| `markets` | `galata-markets` | the archive, the tape, the status folder and the ledger's projection, **read-only**; never the ledger's record | this Mac's tailnet name, port 8780 |
| `risk` | `galata-markets` (it builds `galata-risk`) | the composed configuration only; the book is read from galata-markets | none |
| `algo:<name>` | named on this Mac alone (`GALATA_ALGOS_IMAGE`, or `var/algos.image`); built in the algo's own repository | the composed configuration and the status folder, for its report; nothing of the record | none |

- **The limits are stated, never defaulted.** A container given none gets
  4 CPUs and 1 GiB whatever it runs. A service's line states both, and a
  line that states one is refused by name.
- **Secrets arrive on standard input.** `run-service.sh` reads a service's
  secrets on the Mac with that service's token, and writes them to the
  container, where `with-secrets` receives them. No token
  enters a container. Not `container run -e`: Apple's container writes what
  it is passed that way into its own state, where `container inspect` shows
  it.
- **The broker answers at this Mac's tailnet name and nowhere else.** Its
  port is published on the tailnet address, which a container and another
  machine both reach; `tailscale serve` does not answer a container. While
  the tailnet is down the broker is refused, not published elsewhere. Set
  `[broker] url` to `nats://<this Mac's tailnet name>:4222` when it moves.
- **The broker keeps its streams on a volume of its own**, `galata-nats-store`
  at `/data`, made at its first start and handed once to the image's user.
  Nothing else reads it: it is **a cache of what the archive, the ledger and
  `var/state` hold**, so removing it (`container volume rm galata-nats-store`,
  with the broker stopped) costs the window and nothing else. The buckets
  galata-markets alone writes (`ALGOS`, `STRATEGIES`, `WATCHLIST`, `EXEC`) are kept in
  `var/state` too, and galata-markets rebuilds them from it on an empty volume
  (see "The state folder"). The algo records' change log, `ALGO_CHANGES`, is
  not rebuilt: after a removal `GET /v1/algos/{name}/changes` starts empty,
  and `var/state/algos.jsonl` holds the same changes; algo numbers and old
  client ids are read from it too, so none is given again. `config/nats-server.conf` caps the volume, and the
  cap must exceed the streams' byte caps together. The container runs
  `galata-bus`, which applies the stream table once the server answers and is
  the server meanwhile.
- **The broker's memory limit follows what it keeps.** 256M was measured
  serving capture and the status subjects, before it kept a window. With two
  hours of nine instruments kept it uses 329 MiB, most of it the guest's
  cache of the store; the server itself is under 80 MiB. 1G leaves room for
  fifty instruments' window (`design/measured.md`, "The bus's window, full").
- **A container is given its own roots**, where `[paths]` and `[ledger]` put
  them, and a copy of the configuration taken at each start. A root that
  does not exist is refused, never created.
- **The lane runs every flow in its container, the signals lane among them**
  (`containerise-the-signals-lane`). `derive-the-signals` and
  `update-the-reference` need galata-research, which is private and pinned
  by commit in `py/signals`: `build-images.sh flows` bundles that commit from
  the local checkout (refused if the checkout lacks it), the image installs
  it where the lock looks, and keeps only the installed package. The
  reference store and `var/signals-state` are mounted read-write, so a
  restart loses neither; `reference.local.toml`, beside the deployment's
  configuration, is copied beside the lane's copy of it and nowhere else.
  `container exec galata-flows cereyan runs ls` looks at the lane.
- **Images are built from a tree someone can name.** `build-images.sh`
  refuses uncommitted work, labels each image with `git describe`, and
  gives the builder 8 CPUs and 12 GB: at its default 2 GB the linker is
  killed.
- **An algo is a service of its own** (`add-algo-runner`). Each `algo:<name>`
  line in `var/containers.conf` is one algo, run by `galata-algo`'s runner
  from an image its own repository builds; this repository names no algo,
  and `scripts/check-algo-names.sh` fails if a name the machine states is in
  a tracked file. Adding one never touches galata-markets:

  ```sh
  scripts/algo-token.sh <name>                    # its token into the vault; prints only its SHA-256
  # create its paper account, then, as the operator:
  #   PUT /v1/algos/<name> {"strategy": ..., "alias": ..., "token_sha256": ...}
  #   (a real account adds "venue": ... and "limits": {...})
  echo 'algo:<name>    1     256M' >> var/containers.conf
  scripts/mint-service-tokens.sh algo-<name>      # its read token: the algos password and its own token
  scripts/install-services.sh algo:<name>         # it starts disabled; enable it from the desk
  ```

  Its image carries the private binary as `galata-algos` and this
  repository's `deploy/container/with-secrets`. It is handed the one `algos`
  bus password, which may only read, and its own galata-markets token.
- **The stated limits must fit this Mac.** Every `container` is a VM of its
  own, and `container` accepts limits beyond the machine, which then swaps. A
  start whose stated memory, every line of `var/containers.conf` together,
  exceeds this Mac's is refused, naming both. Containers outside this
  repository (galata-vault, galata-watcher, the image builder) are counted by
  a `reserve` line, which starts nothing. `--status` shows the totals.
- **A check starts nothing.** `scripts/check-container-launch.sh` holds the
  rules above against the launcher's own text and the lines it would start.

---

## Development

```sh
cargo test                 # the full suite; no network access
scripts/check-all.sh       # format, lints, guards, guard harness, tests, the Python lane
scripts/test-guards.sh     # proves each guard can fail
```

**CI runs `scripts/check-all.sh` and nothing else**, so the badge and the
local command always agree. Everything after the dependency fetch runs with
`--offline`, so an accidental network dependency fails instead of passing
quietly.

The gate includes some twenty structural guards under [`scripts/`](scripts).
Each one is planted with a violation by `test-guards.sh` to show it can go
red. Among them:

| Guard | Holds |
|---|---|
| `check-no-float-money.sh` | no floating-point type on a money path |
| `check-clock-discipline.sh` | nothing below the capture loop reads a clock |
| `check-ingest-callers.sh` | nothing reaches past the one archive → normalise → emit path |
| `check-no-transport.sh` | with `capture` off, `galata-datawatch` links no transport |
| `check-venue-boundary.sh` | exactly one module names a venue; everything above the seam holds a `dyn Adapter` |
| `check-vault-reach.sh` | no published crate links the vault |
| `check-secret-reach.sh` | a secret is read in one place |
| `check-grant-coverage.sh` | every NATS subject root is granted to someone |
| `check-feature-matrix.sh` | every advertised feature combination builds |
| `check-package.sh` / `check-tarball-builds.sh` | every crate builds from its own published tarball |

Design documents live in [`design/`](design), with every measured figure and
the tool that produced it in [`design/measured.md`](design/measured.md).
Changes move through `planning/` → `design/` → `openspec/`.

---

## Publishing

Not published yet. **The order is fixed by the dependency graph**, and a
mistake fails partway through a sequence that cannot be undone, because a
crates.io version is permanent:

```text
  galata-wire        no internal dependencies   ─┐
  galata-segments    no internal dependencies   ─┴─ either order
  galata-broker      needs wire
  galata-datawatch   needs wire, segments, broker
```

Every tarball is verified in the gate before any publish:

```sh
cargo package --workspace     # every crate, built from its own tarball
```

This builds a temporary registry under `target/package` and compiles each
unpacked tarball against the *packaged* versions of its siblings, not the
workspace's path dependencies. Inside a workspace, cargo prefers the path
dependency, so without this a crate can build here while relying on a sibling
change its own manifest does not require.

`scripts/check-package.sh` checks what each tarball *contains*.
`scripts/check-tarball-builds.sh` checks that it *compiles*, with default
features and with each feature set this README advertises. Allow a moment
between publishes so the registry index carries each crate before the next
one resolves it. The full procedure is in [RELEASING.md](RELEASING.md).

---

## Roadmap

The ordering rule is: *build first the things whose wrong answer cannot be
recovered.* A byte that was never captured is gone for good, so the record
came before everything else. The full tiered plan, with the reasoning for
each tier, is [`design/roadmap.md`](design/roadmap.md).

### This repository

| Tier | Milestone | Status |
|---|---|---|
| 0 | **The spine**: `galata-wire` and `galata-segments` | done |
| 1 | **The record**: one venue, archive-first capture, gaps as events | done |
| 2 | **HIP-3 dex support** and the venue's universe check; the planned trading calendar was dropped after the record showed all six instruments trade around the clock | done |
| 3 | **The tape**, the bounded reader, compaction, rebuild and retention tools | done |
| 4 | **The broker**: NATS publisher/subscriber, identities and grants | done |
| 5 | **The vault**: configuration and secrets from galata-vault | done |
| 6 | **galata-tower**: the operator UI over the record | done; retired 2026-11-28 |
| 7 | **`rh-chain`**: Robinhood Chain via finalized `eth_getLogs`, with reorgs recorded as rows | done |
| 8 | **`rh-crypto`**: the signed REST poll | built; first live poll pending credentials |
| 9 | **Scheduling**: the cereyan lane, `galata-watch`, launchd services | done |
| 10 | **Publish 0.1.0** of the four crates to crates.io | done, 2026-09-29 |
| 17 | **`derive-xyz`**: options on Derive, a named set whose instruments expire and leave it, and the `option_pricing` dataset | built 2026-11-24; not deployed |

Also in progress or planned here:

- **`pace-by-the-venue-weight`** (built 2026-09-29, deployed 2026-09-29
  19:29Z with `walk_funding_days = 1300` on, no 429). The walk paces each call
  by the venue's stated weight, a 429 is a wait, and the declared widths and
  funding depth are asked after the live subscription. `Budget` is now
  `weight_per_minute`. Still open: the limiter's true shape, whether a 429
  carries `Retry-After`, and history fills on the status surface. See
  [`planning/pace-by-the-venue-weight.md`](planning/pace-by-the-venue-weight.md).
- **`bound-the-replay`** (planned). A view of the tape *as it stood at time
  T*, so a replay host cannot see data that arrived after its simulated
  clock. galata-research's loaders do not need it: they bound on venue time
  (`as_of`, with a candle known at its close), so this waits for a replay
  host that needs what was *received* by T. See
  [`planning/bound-the-replay.md`](planning/bound-the-replay.md).
- **Retention policy** (the operator's decision). `galata-retain` works but
  ships no default horizon.

### The Galata framework

Each later layer reads from the record kept here and never writes to it.

| Phase | Layer | Scope | Status |
|---|---|---|---|
| 1 | **Data foundation** | multi-venue capture, the archive and tape, the broker, the vault, the operator UI | built; 0.1.0 published |
| 2 | **Research** | `galata-research`: candles, trades, quotes, marks, funding and gaps loaded on the clock each has, gaps marked, my margin snapshots decoded; the Deflated Sharpe Ratio and PBO by CSCV, pinned to their papers; next-bar backtests and pre-registered studies | built; 0.x |
| 3 | **Signal generation** | features and signals computed from the tape, published over the same broker, versioned and reproducible from the archive | planned |
| 4 | **Deterministic risk controls** | exposure, limit and loss checks in plain, deterministic code, between every decision and every order; no model can override them | planned |
| 5 | **Agentic strategy execution** | a fine-tuned decision model that turns signals into calibrated probabilities; execution agents size and route orders from them, within the risk limits | planned |
| 6 | **Low-latency order entry** | venue order entry on the same adapter seam as capture, a paper venue before any live one, and latency budgets measured and enforced by the gate | planned |

Two rules carry across every phase:

- **Research reports; it never deploys.** A research result reaches a live
  configuration only through a person. Nothing in research gates, sizes or
  retires anything live.
- **Research comes before the trading half.** Three earlier rewrites of this
  system built trading first and deferred research, and two of them never got
  back to it. Here the harness that says whether a strategy is worth trading
  comes first.

These layers are design intent, not shipped code. Each one moves through
`planning/` → `design/` → `openspec/` before it is built. See
[`planning/README.md`](planning/README.md).

---

## Related repositories

- [**galata-research**](https://github.com/sercanatalik/galata-research): the
  research environment over this record.
- [**galata-vault**](https://github.com/sercanatalik/galata-vault):
  end-to-end-encrypted configuration and secrets.
- [**cereyan**](https://github.com/sercanatalik/cereyan): the scheduler that
  runs the maintenance lane.

## Licence

MIT. See [LICENSE-MIT](LICENSE-MIT).
