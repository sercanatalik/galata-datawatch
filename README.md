<picture>
  <source media="(prefers-color-scheme: dark)" srcset="assets/logo-on-dark.svg">
  <img src="assets/logo.svg" alt="" width="72" align="right">
</picture>

# galata-datawatch

[![check](https://github.com/sercanatalik/galata-datawatch/actions/workflows/check.yml/badge.svg)](https://github.com/sercanatalik/galata-datawatch/actions/workflows/check.yml)
[![MIT](https://img.shields.io/badge/licence-MIT-blue.svg)](LICENSE-MIT)
[![Rust 1.98+](https://img.shields.io/badge/rust-1.98%2B-b7410e.svg)](rust-toolchain.toml)
[![crates.io](https://img.shields.io/crates/v/galata-datawatch.svg)](https://crates.io/crates/galata-datawatch)

**The core of Galata, a Rust framework for algorithmic trading: market data
captured and archived verbatim, served over one HTTP door, measured for
risk, and traded on paper or on real sub-accounts.**

galata-datawatch began as Galata's data layer, and it still is. Every
payload from every venue is stored verbatim before anything parses it, gaps
are recorded as events, and a queryable Parquet tape can be rebuilt from that
archive at any time. Around that record it now runs the services the rest of
Galata stands on:

- **galata-markets**, the one door every client uses;
- **the book's risk** across every venue;
- **signals** computed from the tape;
- **paper trading**;
- **the algo runner**;
- **galata-exec**, the one service that holds a trading key.

The desk, the control room and the watcher are separate repositories, and
each is a client of galata-markets.

> **Status.** The four public crates (`galata-wire`, `galata-broker`,
> `galata-segments`, `galata-datawatch`) were published to crates.io as
> 0.1.0 on 2026-09-29; the next release is 0.2.0 ([CHANGELOG](CHANGELOG.md)).
> The services are unpublished workspace members. They run every day in the
> reference deployment, each in a container of its own on one Mac.

---

## Contents

- [Galata at a glance](#galata-at-a-glance)
- [The repositories](#the-repositories)
- [Design principles](#design-principles)
- [This repository](#this-repository)
- [Venues](#venues)
- [Quick start](#quick-start)
- [Operations](#operations)
- [Documentation](#documentation)
- [Development](#development)
- [Roadmap](#roadmap)
- [Related repositories](#related-repositories)
- [Licence](#licence)

---

## Galata at a glance

Galata covers the whole path from a venue's market data to an order on that
venue:

1. **The record.** Multi-venue capture, archived before it is parsed, with
   every gap stated. *This repository.*
2. **Research.** The record loaded with its semantics applied once, and
   studies judged against selection (the Deflated Sharpe Ratio, the
   Probability of Backtest Overfitting). A strategy is tested only against
   the data it could have seen at the time. *galata-research.*
3. **Proven calculations.** A calculation proven in research moves to
   galata-quant, one pure Rust implementation that production runs and
   research calls. *galata-quant.*
4. **Signals.** Computed from the tape, and reproducible from the archive.
   *This repository.*
5. **Deterministic risk controls.** Plain, auditable code between every
   decision and every order: the whole book's VaR and limits, and each algo's
   limits checked on every order. No model can override it. *This repository.*
6. **Execution.** Algos written as code run on a public runner, against a
   paper venue first and then on real Hyperliquid sub-accounts. *This
   repository and galata-algos.*
7. **The operator's screens.** A desk to trade from, a control room for the
   algos, and a watcher that sends alerts to Telegram. *galata-desk,
   galata-controlroom, galata-watcher.*

Every layer after the first reads from the record kept here, so the record
has to be complete and replayable, and it has to state its gaps. Backtests
and live runs therefore work from the same bytes.

### The system

```mermaid
flowchart LR
    subgraph Venues
        HL["Hyperliquid"]
        DRV["Derive options"]
        RH["Robinhood<br/>Chain · Crypto"]
    end

    subgraph DW["galata-datawatch"]
        CAP["capture<br/>one process per venue"]
        LED["ledger<br/>the operator's accounts"]
        LREC[("ledger record<br/>+ projection")]
        ARC[("archive<br/>the record")]
        TAPE[("tape<br/>rebuildable")]
        BUS{{"galata-bus<br/>NATS + JetStream"}}
        MKT["galata-markets<br/>the one HTTP door"]
        RISK["galata-risk"]
        PAPER["galata-paper"]
        RUN["algo runner"]
        EXEC["galata-exec<br/>+ guard"]
    end

    VAULT["galata-vault<br/>config + secrets"]
    FLOWS["cereyan lane<br/>compact · rebuild · watch · signals"]
    RES["galata-research"]
    QUANT["galata-quant"]
    DESK["galata-desk"]
    CTRL["galata-controlroom"]
    WATCH["galata-watcher<br/>→ Telegram"]
    ALGOS["galata-algos<br/>(private)"]

    HL & DRV & RH --> CAP
    HL & DRV --> LED
    CAP -- verbatim first --> ARC
    LED --> LREC --> MKT
    CAP & LED -- normalised --> BUS
    ARC --> TAPE
    FLOWS --> ARC & TAPE
    TAPE & ARC & BUS --> MKT
    MKT --> RISK -- "risk.>" --> BUS
    BUS --> PAPER -- "accounts.paper.>" --> BUS
    ALGOS -. built on .-> RUN
    RUN -- orders --> MKT -- exec.orders --> EXEC --> HL
    DESK & CTRL & WATCH --> MKT
    DESK -. manual orders .-> HL
    VAULT -. boot-time config .-> DW
    TAPE --> RES -. proven .-> QUANT
    QUANT --> RISK & FLOWS
```

Three paths cross the system:

- **Market data.** A venue's payload is archived, then normalised and
  published on the bus as `markets.<venue>.<ticker>.<kind>`, then projected
  into the tape. galata-markets serves the window of the bus and the history
  of the tape together, so a client never connects to the bus.
- **Accounts.** `galata-ledger` records the operator's own accounts the same
  way: verbatim, gaps stated, nothing computed. That covers fills, funding,
  transfers, liquidations and, on Derive, what each expired option paid.
  galata-paper publishes paper
  accounts in the same vocabulary, so every screen shows a paper account as it
  would a real one.
- **Orders.** An algo places through galata-markets, which checks the order
  against the algo's record: its strategy, its scope and its limits, whether
  it is enabled, and, while it is paused, whether the order only reduces its
  position. Only then does the order reach galata-paper, or, for a real
  account, galata-exec. galata-exec checks the order again and signs it for a
  sub-account. It cannot act on the master account, move funds or change
  leverage. While galata-exec is silent, its guard cancels every open order.

---

## The repositories

| Repository | What it is | Talks to | Visibility |
|---|---|---|---|
| **galata-datawatch** | capture, the archive and tape, the bus, galata-markets, risk, signals, paper, the algo runner, galata-exec | the venues; vault for config | public, this one |
| [**galata-desk**](https://github.com/sercanatalik/galata-desk) | a native macOS desk: a Hyperliquid account traded from one window, Derive options watched beside it, the whole book's risk across venues | galata-markets; Hyperliquid for its own orders | public |
| [**galata-controlroom**](https://github.com/sercanatalik/galata-controlroom) | the operator's macOS app for the algos: how each one and its runner stand, what it has made and done, and the switches to enable, disable, pause, resume and set its limits and params | galata-markets only; it keeps no state of its own | public |
| [**galata-watcher**](https://github.com/sercanatalik/galata-watcher) | an always-on watcher that tells you on Telegram about fills of take-profits and stop-losses, liquidations, nearness to liquidation, price levels, market moves, digests and service health | galata-markets; Telegram | public |
| [**galata-quant**](https://github.com/sercanatalik/galata-quant) | Galata's proven calculations as pure Rust, with PyO3 bindings: VaR, covariance, valuation | linked by galata-risk, galata-signals and galata-research | public |
| [**cereyan**](https://github.com/sercanatalik/cereyan) | the scheduler that runs the maintenance and signals lane here, and the watcher's lane | the binaries it runs | public |
| [**galata-vault**](https://github.com/sercanatalik/galata-vault) | end-to-end-encrypted configuration and secrets; the single source of both | every service, at boot | private |
| [**galata-research**](https://github.com/sercanatalik/galata-research) | the record as polars or DuckDB with its semantics applied once, and marimo studies judged by DSR and PBO | the archive and tape, read-only | private |
| **galata-algos** | the algos themselves, each an `impl galata_algo::Algo`, built into an image of its own | galata-markets, through the runner | private |
| **galata-tower** | the former operator UI over the record | | private; retired 2026-11-28 |

**What is public and what is not.** This repository holds the runner and
the rules every algo trades under. It names no algo, account alias or
strategy, and states no position, limit or figure of the operator's book.
Those stay in the private repositories and in the vault.

---

## Design principles

| Principle | What it means in practice |
|---|---|
| **Archive first** | Every payload lands verbatim before a parser sees it. A parse bug costs a re-run, never the data. |
| **Gaps are events** | Every absence is written down with its cause and bounds. Nothing is inferred from missing rows. |
| **The tape is a cache** | Delete it and `galata-tape-rebuild` writes it again, byte for byte, from the archive. |
| **The frontier is a listing** | "How far am I durable?" is answered from directory entries, with no Parquet decode. |
| **Venues are features** | A venue that is not compiled in cannot be reached, and a guard checks that. |
| **No float money** | Prices and sizes are decimals end to end. A guard fails any `f64` on a money path. |
| **The loop owns the clock** | Adapters are pure and clockless, so every normalisation can be replayed in a test. |
| **One door** | Clients read market data, accounts, risk and signals from galata-markets with a token, and never connect to the bus. galata-markets links no venue transport. |
| **One key holder** | Among the services, only galata-exec holds a venue trading key, and only for sub-accounts. Every algo order is checked twice, first by galata-markets and then by galata-exec. |
| **Research reports; it never deploys** | A research result reaches a live configuration only through a person. |

---

## This repository

Thirteen crates. Four are published to crates.io; the rest are the services
and the rules they share.

| Layer | Crate | Holds | Published |
|---|---|---|---|
| **Vocabulary** | [`galata-wire`](crates/galata-wire) | `Envelope`, `Event`, `Kind`, `Series`, `Ticker`, `Num`: how an instrument is named and what an event carries | yes |
| | [`galata-broker`](crates/galata-broker) | subjects, identities and grants, the NATS publisher and subscriber, the stream table | yes |
| **The record** | [`galata-segments`](crates/galata-segments) | durable Parquet segments: write, sync, rename, compact | yes |
| | [`galata-datawatch`](crates/galata-datawatch) | the venue seam, the capture loop, the archive, the tape, the ledger, and the operator binaries | yes |
| | [`galata-datawatch-vault`](crates/galata-datawatch-vault) | capture and the ledger configured from galata-vault, kept apart so the published crates link none of it | no |
| **Serving** | [`galata-markets`](crates/galata-markets) | the one HTTP door: tape, candles, prices, instruments, accounts, risk, signals, the watchlist, strategies, paper orders, the algos' records | no |
| **Book and risk** | [`galata-book`](crates/galata-book) | what a holding is a holding of, and how fills become positions, in exact decimals | no |
| | [`galata-risk`](crates/galata-risk) | the whole book's VaR, gross, factors and limits, each strategy's share, each paper account as a book of its own | no |
| | [`galata-margin`](crates/galata-margin) | advice on where to place a Derive option's perpetual hedge, costed against the book; it acts on nothing | no |
| **Signals** | [`galata-signals`](crates/galata-signals) | the signals computed in Rust over the tape with galata-quant, written through one checked commit | no |
| **Trading** | [`galata-paper`](crates/galata-paper) | paper orders executed against the bus's market data, published as accounts; it reaches no venue | no |
| | [`galata-algo`](crates/galata-algo) | the algo runner: one privately written algo per process, every order through galata-markets | no |
| | [`galata-exec-core`](crates/galata-exec-core) | deterministic order transitions, quote and target controllers, recovery and [execution guarantees](design/execution-protocol.md) | no |
| | [`galata-exec`](crates/galata-exec) | the one process that signs real orders, for sub-accounts only, and the guard that cancels when it goes quiet | no |

A process that only needs to *hear* market data takes the first two crates,
and links no columnar format:

```toml
galata-wire   = "0.1"
galata-broker = "0.1"
```

Every binary and what it does is listed in [`docs/crates.md`](docs/crates.md).

---

## Venues

```sh
cargo add galata-datawatch --features rh-chain
```

| Feature | Venue | Source | Credential |
|---|---|---|---|
| `hyperliquid` | Hyperliquid perps, including HIP-3 dexes | WebSocket stream | none |
| `derive-xyz` | Derive (derive.xyz) options, with each underlying's index and perpetual, and perpetuals watched on their own | WebSocket stream, reference data by REST | none |
| `rh-chain` | Robinhood Chain (Arbitrum Orbit L2) tokenized equities | block cursor over `eth_getLogs`, bounded at finalized | provider RPC key |
| `rh-crypto` | Robinhood Crypto Trading API | signed REST poll (Ed25519) | API key + private key |

Capture follows each venue's pinned set and a shared watchlist, which
galata-markets alone writes. An instrument added there is captured within
seconds, with no restart. Every venue's reference data lands in one format,
and a venue can live in a crate of your own: `Adapter` is the extension
point, and a test builds an out-of-tree venue to prove it. See
[`docs/capture.md`](docs/capture.md).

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

## Operations

The reference deployment runs every service in a container of its own under
Apple's [`container`](https://github.com/apple/container). Each service's
CPUs and memory are stated and never defaulted.

| Service | Runs |
|---|---|
| `nats` | `galata-bus`: the broker, its grants and streams |
| `capture:<venue>` | one venue's capture |
| `ledger:<venue>` | one venue's accounts |
| `flows` | the cereyan lane: compaction, tape rebuilds, the record's judge, signals |
| `markets` | galata-markets, reading the archive, the tape and the ledger's projection read-only |
| `risk` | galata-risk |
| `paper` | galata-paper |
| `exec:<venue>`, `exec-guard:<venue>` | galata-exec and its guard, on Hyperliquid and Derive, each with a key of its own |
| `algo:<name>` | one algo, from an image built in its own repository |

galata-markets and galata-exec are built into one image, and they are
deployed together.

### Configuration and secrets

Configuration and secrets come from
[galata-vault](https://github.com/sercanatalik/galata-vault).
`scripts/run-service.sh` reads each service's secrets on the host with that
service's own token, and writes them to its container on standard input. No
token enters a container, and no secret is passed in a container's
environment, where `container inspect` would show it.
For the vault tools, the configuration document and its overlays, and every
service's start, see [`docs/operations.md`](docs/operations.md).

---

## Documentation

| Document | Covers |
|---|---|
| [Capture: architecture and venues](docs/capture.md) | the one path a payload takes, connection liveness, the bus window and its declared holes, every venue |
| [Storage and the tape](docs/storage-and-tape.md) | the archive's layout, querying the tape, candles at a period |
| [The account ledger](docs/account-ledger.md) | recording the operator's own accounts, Derive's session keys |
| [galata-markets](docs/galata-markets.md) | every route: tape, candles, prices, risk, the watchlist, accounts, paper orders, strategies, the algos' records |
| [Real orders](docs/execution.md) | algos on real accounts, galata-exec and its guard, setting up a sub-account; on Derive, the session keys, MMP, the shares and the order lifetime |
| [The position snapshot](docs/position-snapshot.md) | a book between two times, for a calculator: positions, bookings, prices and what is missing |
| [Paper trading](docs/paper-trading.md) | galata-paper's fills, fees and accounts |
| [Margin advice](docs/margin-advice.md) | placing an option's hedge, costed against the book |
| [Signals](docs/signals.md) | reading the newest computed signals |
| [The state folder](docs/state-folder.md) | what is authoritative, and that nothing is copied off this machine |
| [Operations](docs/operations.md) | configuration and secrets, scheduled maintenance, launchd services, containers |
| [Crates and binaries](docs/crates.md) | every binary and what it does |
| [Development and publishing](docs/development.md) | the gate, the structural guards, the crates.io order |
| [Roadmap](docs/roadmap.md) | the tiers of this repository and the phases of the framework |

Design documents live in [`design/`](design). Every measured figure and the
tool that produced it are in [`design/measured.md`](design/measured.md).
Changes move through `planning/` → `design/` → `openspec/`.

---

## Development

```sh
cargo test                 # the full suite; no network access
scripts/check-all.sh       # format, lints, guards, guard harness, tests, the Python lane
scripts/test-guards.sh     # proves each guard can fail
```

**CI runs `scripts/check-all.sh` and nothing else**, so the badge and the
local command always agree. The gate holds some twenty structural guards:
no float on a money path, no clock below the capture loop, one module that
names a venue, no transport in galata-markets, no vault in a published
crate, every bus subject granted to someone. `test-guards.sh` plants a
violation for each guard to show it can fail. See
[`docs/development.md`](docs/development.md).

---

## Roadmap

The ordering rule is: *build first the things whose wrong answer cannot be
recovered.* A byte that was never captured is gone for good, so the record
came before everything else.

| Phase | Layer | Status |
|---|---|---|
| 1 | **Data foundation**: capture, the archive and tape, the broker, the vault | built; 0.1.0 published |
| 2 | **Research**: galata-research, judged by DSR and PBO | built; 0.x |
| 3 | **Signals**: computed from the tape, served by galata-markets | built |
| 4 | **Deterministic risk controls**: the book's VaR and limits, each algo's limits on every order | built |
| 5 | **Strategy execution**: algos on the runner; a decision model that turns signals into calibrated probabilities | runner built; the model is planned |
| 6 | **Order entry**: paper first, then real Hyperliquid sub-accounts; latency budgets enforced by the gate | built for Hyperliquid; latency budgets planned |

**Research comes before the trading half.** Three earlier rewrites of this
system built trading first and deferred research, and two of them never got
back to it. The tiers of this repository, and what is in progress, are in
[`docs/roadmap.md`](docs/roadmap.md). The reasoning behind each tier is in
[`design/roadmap.md`](design/roadmap.md).

---

## Related repositories

See [The repositories](#the-repositories) for the whole of Galata. External
pieces:

- [**NATS**](https://nats.io): the bus, with JetStream for its windows.
- [**Apple `container`**](https://github.com/apple/container): what each
  service runs in.

## Licence

MIT. See [LICENSE-MIT](LICENSE-MIT).
