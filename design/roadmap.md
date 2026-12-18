# galata-datawatch — roadmap

*What gets built, in what order, and why that order. Written 2026-09-20 from an
exploration of `legacy/galata-legacy`'s datawatch slice, galata-vault,
galata-tower and cereyan.*

> **galata-tower was retired on 2026-11-28** (`retire-galata-tower`): its
> repository is deleted and the deployment no longer runs it. What follows
> about it is the plan as written; market data and status now reach screens
> through galata-markets.

The ordering rule is **not** dependency alone. It is: *the things whose wrong
answer is unrecoverable come first.* Every byte not captured is gone forever,
and every gap row written before clipping exists is a row whose `clipped`
column lies. Those constraints, not the dependency graph, put sessions at
Tier 2 and the broker at Tier 4.

---

## What is decided

| | |
|---|---|
| workspace | `galata-datawatch/`, four published crates, lockstep version |
| licence | MIT |
| venues | `hyperliquid` · `rh-chain` · `rh-crypto`, as cargo features |
| instruments | BTC · ETH · HYPE (main dex) · WTIOIL · XYZ100 · GOLD (`xyz` HIP-3 dex) |
| capture | `bbo` only — no `l2Book` — plus trades, candles, `activeAssetCtx` |
| ticker | the venue's own symbol; the dex prefix is composed, never stored |
| config | galata-vault authoritative, file source for tests and library users |
| broker | NATS stays, in its own crate, so a consumer links no parquet |
| tape schema | a **public API** under semver — safe because it is rebuildable |
| scheduling | cereyan, by subprocess, with an exit-code taxonomy |
| UI | galata-tower: axum server and React in one repo (retired 2026-11-28) |
| ledger | account state, in this workspace: perp positions and margin, fills, funding, liquidations and every transfer that touches perp margin. Hyperliquid first. Many venues, many accounts |
| accounts | declared by alias in the vault document; the address is a vault variable; Hyperliquid sub-accounts are **discovered** under a declared master |
| ledger scope | spot balances and vault equity are **out**. A transfer into either is still recorded, as an event that leaves perp margin |

## What is still open

- ~~**Tier 7's entry question.**~~ **Confirmed**, and the last piece landed
  2026-09-21: capture at the head, the reader bounded at finalized, reorgs as
  rows — *and* `crate::reorg` to apply them. Capturing at the head means the
  record holds rows the chain later replaces; until something said **which**, a
  reader had the contradiction and no way to use it.
- ~~**`bbo` volume.**~~ **Measured, and the worry was right**: both channels on
  one socket for 75 s put `bbo` at **4.0× the bytes** and 43× the messages of
  `l2Book`. Event-driven is the cost, not the saving. It is still the right
  choice, for the other reason — 43× as many distinct tops, and *the top of
  book as it moved* is what the dataset is. 5.5 MiB/day/ticker compressed,
  against the predecessor's 44 MB/day/ticker for candles.
- **Retention — a decision, not a question.** Absence of a `[retention]` block
  means keep everything. Nothing measurable resolves how long market data is
  worth keeping; it is the operator's, which is why no horizon has a default,
  `galata-retain` exits 3 with no block, and `--delete` is explicit. The only
  thing that changes it is a storage bill.
- **A unified account's collateral is spot USDC** (Tier 12). Legacy measured it
  on 2026-09-03 (`legacy/galata-legacy/design/measured.md`, *the account skew,
  decomposed*): on a unified account, perps `accountValue` is margin held plus
  unrealised, **0 while flat**, and the realised cash sits in the spot USDC
  balance. Spot is out of scope, so a snapshot of a unified account shows its
  perp margin and not its equity. **Decided 2026-09-25:** a unified account's
  equity is recorded as *not held*, with the reason, and the fold's transfers
  (Tier 13) account for the cash. No spot figure is read.
- ~~**Whether each HIP-3 dex keeps its own margin** (Tier 12).~~ **Settled
  2026-09-25, measured**: `clearinghouseState` with `"dex": "xyz"` answers
  with its own `marginSummary`, and on 4 of 4 accounts the two dexes' answers
  had different `accountValue`s (`design/measured.md`). A snapshot is per
  (account, dex), as built.

---

## The crates

```
  galata-wire        vocabulary                     serde only
  galata-broker      Publisher/Subscriber + NATS    wire + async-nats
  galata-segments    durable parquet segments       parquet + arrow
  galata-datawatch   record · seam · loop · tape    all three
```

A downstream algo project takes `galata-wire` and `galata-broker` and links no
parquet — which is the wall legacy's `algo-fast` reached for and did not get,
because 18 crates depend on `galata-ingest` just to reach the bus.

---

## Tier 0 — the spine

*Pure, offline, fully testable without a network. Nothing else compiles without
it.*

**`galata-wire`** — trimmed from legacy's 4,999 lines to roughly 1,200 by
leaving behind `trading.rs`, `statistics.rs` and the acting path.

- `Envelope` · `Event` · `Address` · `Origin` · `Kind` · `Series` · `Ticker` ·
  `Venue` · `Market` · `Num`/`Token` · `SCHEMA_VERSION`
- Token validation: `a-zA-Z0-9_-`, max 64. A subject is constructed, never
  interpolated.
- **New vocabulary:** `Series::{Quotes, Transfers, Mints}`,
  `Kind::{Quotes, Transfers, Mints, Reorgs}`,
  `GapCause::{PollFailed, Throttled, Reorg}`.

**`galata-segments`** — legacy's 1,165 lines plus the cursor generalisation.

- `SegmentWriter`: buffer → write → `sync_all` → rename → sync the directory.
  **Rename is the commit.**
- Row group size **16,384** — the measured knee. Statistics on `recv_micros`
  only; no page index, no embedded arrow schema.
- **The cursor generalises** from `i64` micros to
  `Cursor::{Time{micros}, Block{number}, Seq{stream}}`. The archive names a
  segment by its source's cursor; the tape by stream sequence.
- `list_segments` · `partitions` · `frontier` · `last_committed` ·
  `read_segment_range` (row-group pruning from footer statistics) ·
  `compact_partition` with an advisory `flock` hold · `overdue_closed`.

**Guards from day one:** `check-workspace-deps.sh`, `check-release-hygiene.sh`,
and `test-guards.sh` proving each guard can fail.

> **Exit:** `cargo test` green, no network touched, segments round-trip under
> every cursor variant.

---

## Tier 1 — the record, one venue, no broker, no tape

*The first thing that can be run against a live venue and soaked.*

- **`record/`** — `Payload` · `Archive` · `Failure` · `PayloadAddress` and the
  eight-column schema. Durability follows `Origin`, never a caller's choice.
  `.clean-shutdown` distinguishes a kill from a stop.
- **`venue/`** — the `Adapter` trait (pure: `normalise` · `classify` ·
  `declaration` · `channel_of`), `Declaration` · `Paging` · `Budget` ·
  `ConnectionPolicy` · `Symbols`.
- **`source/`** — the trait, and `Source::Stream` only. **This is the split
  legacy never made**: `capture/src/run.rs:645` calls
  `tokio_tungstenite::connect_async` directly, and the seam abstracts framing
  but not transport.
- **`ingest.rs`** — the one path: archive → normalise → emit, with
  `catch_unwind` around the adapter and a `NullSink`.
- **`capture/`** — the loop that owns the clock: `clock` · `coverage` ·
  `subscriptions` · `session` · `walk` · `status`.
  **And the walk has a live form** (2026-09-25, `fill-mid-run-gaps`): the
  boot walk resumes from the latest receipt and never looks behind it, so a
  session lost mid-run left candles and funding the venue would hand back
  missing. Capture now queues each gap it publishes while running on a
  historical series and asks for it once the bar of the loss has closed, as
  its own task, one at a time at the walk's pace, taken between frames so the
  socket is never waited on or cancelled. The record held 216 gaps that day,
  every one a restart gap: nothing had needed this yet.
  **And it keeps the widths the venue lets go** (2026-09-25,
  `walk-the-coarse-candles`): the venue serves ~5,000 bars per width on a
  rolling window, and only `1m` was kept, so `1h` and `4h` history was
  leaving uncaptured a day at a time. `walk_candles = ["1h", "4h", "1d"]` asks
  each for its whole reach on every boot, and `--import` took the rescue saved
  that morning into the record through the one path.
- **`adapters/hyperliquid`** — BTC, ETH, HYPE. `bbo`, `trades`, `candle`,
  `activeAssetCtx`. `RotateAhead { observed 624s, rotate 480s, ping 20s }`.
- **`config/`** — file source only, `Origin::File`. Trimmed hard from legacy's
  6,679 lines: no `[algo]`, `[account]`, `[producer]`, `[allocator]`.
- **bin `galata-datawatch <venue>`**, and `measure` carried from legacy.

**Guards:** `check-ingest-callers.sh` (no sixth caller reaches past the one
path), `check-clock-discipline.sh` (nothing below capture reads a clock),
`check-venue-boundary.sh` (one module names a venue).

> **Exit:** a **4-hour soak**, three instruments. Answers the open `bbo` volume
> question and produces the per-ticker MB/day table this project sizes disk
> from. Bytes on disk; no broker, no vault, no tape.

---

## Tier 2 — the HIP-3 dex, and the calendar that turned out not to exist

*Done, and partly disproved. Kept in full because the disproof is the useful
part.*

- **HIP-3 dex support.** `Config` gained a per-instrument `dex`; `Symbols` maps
  `"xyz:XYZ100" → "XYZ100"` and the `:` never reaches a `Ticker`. Legacy's
  `symbols.everywhere(instrument, instrument)` self-mapping would have failed at
  `Ticker::new`, and does not exist here.
- **A duplicate ticker across dexes is refused at load**, naming both. HIP-3 is
  permissionless, so two dexes may each list `GOLD`, and within one venue
  `ticker` is a column, not a partition.
- **The universe check**, which was not planned and turned out to matter more
  than anything else in this tier: an unlisted coin is answered by a **hang-up**
  rather than a refusal, taking every other subscription on the socket with it.

### What was planned here and is NOT being built

This tier assumed `WTIOIL, XYZ100, GOLD` ran Sun 18:00 ET → Fri 17:00 ET and
planned `[hours.*]`, a `sessions` dataset and gap clipping against it.

**The record disproves the premise.** All three trade every hour of the weekend;
see `design/measured.md`. There is no calendar to clip against, every shipped
instrument is continuous, and `Clipped::Continuous` is already what they are
configured with.

Building the machinery anyway would mean a component with no caller and no test
that was not invented for it — and the *wrong* calendar would have been actively
harmful, clipping a real Saturday outage to a zero-length gap marked tight.

What is kept is the rule and the tool: **a calendar is measured before it is
declared**, and `examples/when-open.rs` is the measurement. The predecessor's
`design/datawatch/trading-hours.md` remains the design to build from when an
instrument with real hours arrives — most likely at Tier 7, where a venue serves
its hours from an endpoint rather than having them declared, which is a
different shape from the one planned here.

> **Exit:** six instruments on one socket, across two dexes, with the calendar
> question **answered from the record rather than assumed**. The thesis test —
> *a stack that assumes 24/7 for one crypto perp will guess catastrophically for
> a hundred instruments across five calendars* — survives intact and moves to
> the venue that first has a calendar. What this tier actually proved is the
> half nobody writes down: **guessing that a market is closed is the more
> dangerous guess.**

---

## Tier 3 — the tape, and the maintenance jobs

*The product. Done, except the watcher.*

- **`tape/`** — `kind=/date=`, rows sorted `(venue, ticker, at_micros)`, named by
  stream-sequence range. **Ticker is never a directory.**
- **`venue` is a column and NOT a partition level.** The roadmap said "a column,
  not *only* a partition level"; measured on DuckDB 1.5.5, a value carried both
  ways has a value that **depends on a reader flag**. One fact, one place.
- **The `quotes` dataset** — a pushed `bbo` and a polled best-bid-ask in one
  shape. Verified: cross-venue BTC is one predicate on one table.
- **`rebuild/`** — archive → **the one path** → tape. Determinism proved
  byte-for-byte on a frozen copy of a real archive.
- **`reader/`** — `view()` takes **no bound argument**. The bound is the minimum
  durable frontier across scopes, and on the first real tape it came out ten
  sequences short of the maximum, which is the invariant earning its keep.
- **`retain/`** — no horizon has a default; dry-run by default; `--delete`
  explicit; **unknown means untouched**.
- **bins** `galata-compact` · `galata-tape-rebuild` · `galata-retain`, with the
  **exit-code taxonomy legacy owed and never paid**: `0` done · `1` broken ·
  `2` bad argument · `3` held / nothing to do. Verified, all three.
- `check_layout` — a ticker directory, a **venue** directory, an unknown
  dataset, a date the calendar refuses, overlapping ranges.

### Still open in this tier

- ~~**`galata-watch`**~~ — **built**, in Tier 9 where it belongs: it watches the
  record rather than the scheduler.
- ~~**A `--replace` flag for the rebuild.**~~ **Done**, and it was not a
  convenience: Tier 9 runs the rebuild from a scheduler, every scheduler
  retries, and a retry after the archive has grown wrote both copies.
  **And it took rows it had not rebuilt** (2026-09-25, `replace-by-source`):
  the tape dates rows by the venue's time and a boot's walk receives old
  history today, so a partition holds several receipt days and replacing one
  removed the others'. Measured on a copy of the real record — no order of
  per-day rebuilds converged. Replacement is now by venue **and** receipt day,
  each stated in the segment's footer (`design/measured.md`).
- ~~**`stream_seq` is not unique across restarts.**~~ **Fixed**: the loop seeds
  the archive from the clock it already reads, because
  `check-clock-discipline.sh` forbids the archive reading one itself. Verified
  on two real restarts — 2,337 payloads, 2,337 distinct sequences, zero
  collisions.

- ~~**Settled funding only as deep as capture.**~~ **Done 2026-09-26**
  (`walk-the-funding-history`): `walk_funding_days` asks a stated depth of
  settled funding every boot, as `walk_candles` does for bar widths, because
  a walk that resumes from the receipt clock reaches back only to when capture
  began. **And the premium is carried** (`carry-the-settled-premium`): the
  rate is the floor whenever the clamp does not bind, so it cannot say how far
  the perp traded from its oracle, and the premium can.
- ~~**`pace-by-the-venue-weight`**~~ **Built 2026-09-29, deployed 19:29Z the
  same day** with `walk_funding_days = 1300` on and no 429 (`design/measured.md`).
  `Budget.weight_per_minute`, and each `Paging` states a `RequestCost`
  (Hyperliquid: candles 20 + 1/60 rows, funding 20 + 1/20, quoted from the
  docs). Every call waits its own expected weight at the share, so a full
  funding page at 0.25 waits 9 s and a one-bar settle 4.2 s. A 429 is a wait:
  `Retry-After` or a minute, then the same page, three times at most at boot;
  a throttled fill holds every fill. **Option B:** the boot walk keeps only
  the live width, and `walk_candles` and `walk_funding_days` are asked as
  history fills inside the live loop, capped by `walk_cap` pages and reported
  on completion, so the restart hole stays seconds whatever the depth.
  Measured first (option D): 50 full funding pages, 2,250 documented weight,
  took 24 s with no 429, and the 09-28 walk met its first at ≈2,300 in ≈30 s
  (`design/measured.md`). The venue's burst is not paced to.
  [Planning](../planning/pace-by-the-venue-weight.md).
- **`bound-the-replay`**: **NOT PROPOSED.** Named 2026-09-25. `view()` is
  bounded at the durable frontier, and nothing can say *the view as it stood at
  T*, which a replay host needs. Carries forward legacy's `reader-replay` as a
  separate crate, with the position mapped from receipt time through the
  archive. It lands only with its first caller, `galata-research`. Written up
  in [`planning/bound-the-replay.md`](../planning/bound-the-replay.md).
  **Checked 2026-09-25: still no caller.** `galata-research` is Python and
  reads the tape's parquet directly; it bounds by `as_of` on each bar's close
  and never holds this reader. A Rust replay reader has a caller only once a
  Rust host does, or once research reaches the tape through a binding.

> **Exit, met:** `SELECT * FROM read_parquet('tape/kind=quotes/**/*.parquet')`
> in DuckDB returns six instruments with their venues **and needs no flags**,
> and `galata-tape-rebuild` run twice over a frozen archive writes identical
> segment names and identical bytes.

---

## Tier 4 — the broker

*Done.*

- **`galata-broker`** — `Publisher`/`Subscriber`, `NatsPublisher`,
  `NatsSubscriber`, `BrokerIdentity`, `Subject`, `encode`. Depends on
  `galata-wire` and **nothing else of this workspace**; measured at zero
  parquet and zero arrow crates, and held by `check-workspace-deps.sh`.
- **The boot asymmetry, verified against a real server.** Absent → warn and run
  on a `NullSink`. Identity refused → exit non-zero, naming the identity and the
  variable, never the secret.
- **`NatsSink`** bridges the **synchronous** `Sink::emit` to the async client
  across a bounded channel. `try_send`, never `send`: a full channel drops and
  counts rather than blocking the thread that is archiving. Drops appear on the
  status surface as `sink_dropped`.
- `Subject` lives in the broker rather than the vocabulary — a subject is a bus
  concept, and the record and the tape have none.

### Still open in this tier

- ~~**`status.<venue>` is not published yet.**~~ **Done**, and verified with a
  second process holding `status.>` against a real server. The file is still
  written **first**, because the surface that reports a broker outage must not
  be a publish.
- ~~**Grants.**~~ **Done**, and the predecessor's inverted-table bug was
  reproduced rather than taken on trust: `allow: []` means *allow everything*,
  and review, unit tests and `nats-server -t` all still miss it.
  `check-grant-coverage.sh` refuses a root granted to nobody.

> **Exit, met:** a second process subscribed `markets.hyperliquid.BTC.quotes`,
> received live envelopes carrying their archive sequence, and links no parquet.

---

## Tier 5 — the vault

*Built against the published `galata-vault 0.5` SDK.*

The first release was `0.1.0` on 2026-09-21. `0.4.0` consolidated the former
ten packages into one feature-gated crate. The current release is `0.5.0`,
whose `gv` uses a token file or refuses, which is what lets the services
start through `gv run`. The
unpublished `galata-datawatch-vault` member now resolves that registry package;
its root API required no source migration.

`Config::load_from_str` takes text and provenance rather than a path, and
`Origin::Document { name, version }` has existed since Tier 0. The vault-backed
member fetches the document once, then sends the exact text through that same
validator:

```rust
let vault = Vault::from_env()?;
let config = VaultConfig::fetch(&vault, "datawatch")?;
```

**The published crates take no vault dependency to be vault-backed.** The
dependency stops at a fifth, unpublished workspace member, and
`check-vault-reach.sh` asks Cargo rather than trusting the boundary to a
comment.

### Done

- **`ConfigSource` / `SecretSource`**, with `FileSource`, `EnvSecrets`,
  `VaultConfig`, and `VaultSecrets`.
- **`Secret`** — no `Display`, and a `Debug` that withholds. A secret reaches a
  log through the most ordinary line somebody writes.
- **Both `GALATA_CONFIG` and `GALATA_CONFIG_DOCUMENT` set is refused**, naming
  both. The rule is a pure function, so it is tested — this workspace forbids
  `unsafe` and setting an environment variable is `unsafe` in edition 2024, so
  a rule that read the environment for itself could not have been.
- **`check-secret-reach.sh`** — a secret is read in one module, and no vault
  authentication variable is named anywhere. `GV_TOKEN` and `GV_TOKEN_FILE` are
  the vault's rule, stated once, in the vault.
- **One credential at boot.** A config-only document uses `config` scope. A
  broker-backed document uses one `read` credential, preferably restricted by a
  secret allow-list. A child vault is the deployment answer when cryptographic
  isolation is required; two role-specific tokens are not a supported mode.
- **The 0.5 dependency boundary.** Under Cargo 1.98.1, the vault resolves 268
  packages alone and adds 149 to the `bin` Datawatch tree (`337 -> 478`). The
  old `221 / 104 / 310 -> 414` table is retained in `design/measured.md` as the
  0.1 measurement it was, not as the current cost.

> **Exit:** `hyperliquid` still builds with
> `--no-default-features --features hyperliquid` — no vault, no broker — and a
> configuration from a document refuses exactly as one from a file does.

---

## Tier 6 — galata-tower (retired 2026-11-28)

*One repo, both halves. The cereyan pattern, already proven in this tree.*

- **server** — axum over `galata-segments` (partitions, frontier,
  `overdue_closed`, gaps, failures), `galata-broker` (status and market
  streams), and `galata-datawatch` with `default-features = false` for the tape
  schemas. **Never the capture loop.**
  - **Done here already**: `capture` is a feature, default on, and a tree built
    without it links **zero** transport crates — 541 down to 279.
    `check-no-transport.sh` holds it. The server can be written against the
    thin build from its first line rather than acquiring a dependency on
    something in the fat one.
- **contract** — `utoipa` → committed `openapi.snapshot.json` →
  `openapi-typescript` + `openapi-fetch`, with a `--check` mode failing CI on
  drift. This replaces legacy's hand-generated fixtures and two-sided drift
  test with one generated source of truth.
- **ui/** — the existing React app moved from the repo root. Symbol list per
  venue, record monitoring beside live status, `lightweight-charts` over the
  tape's candles.
- **`rust-embed`** with `#[folder = "$CARGO_MANIFEST_DIR/ui/dist"]` — one binary
  serves API and screen.
- ~~`check-no-float-money.sh` gains its **Rust twin**: no `f64` in any type
  that crosses the contract.~~ **Done, and it lives here** rather than in the
  tower: the types it guards are `galata-wire`'s. Three rules — no float field
  in the vocabulary, no `serde-float` on `rust_decimal`, no float arrow column
  — each watched failing on its own plant.

> **Exit:** `./galata-tower` on `:8777` shows six instruments, their ages, the
> record's segment counts per closed day, and a chart — with no node process
> running.

**Exit, met through the API — 2026-09-24**, against the release tower (on
`:8787`, because an operator's tower already held `:8777`) and the real
record: six instruments with their ages (`/v1/instruments`: BTC, ETH, HYPE,
GOLD, XYZ100, CL, each last seen 61.4 h before — capture has not run since
2026-09-22), segment counts per closed day (`/v1/overdue`), 19,041 candle rows
behind the chart (`/v1/tape/candles`), the page served by the binary alone,
and no vite or node server running. **Not observed: the chart rendering on
screen** — no browser was reachable from the session, and a pixel is not
something the API can vouch for.

**Noticed and left alone:** the real `var/archive` has never been compacted —
`venue=hyperliquid/kind=quotes/date=2026-09-20` holds 1,101 segments —
because the Tier 9 lane is not installed on this machine. Compacting the
operator's record is the operator's step.

---

## Tier 7 — rh-chain

*Done, and it proved the seam. Verified against the live chain throughout.*

- **`Source::Cursor` over `eth_getLogs`, paging by block.** Measured: twenty
  consecutive blocks carry **four distinct timestamps**, so a time cursor names
  about nine blocks and asking for what follows skips eight of them.
- **The seam actually takes it now.** `Transport::{Stream, Cursor}` and
  `streaming() -> Option<&dyn Streaming>`. The four websocket methods left the
  general trait; rh-chain implements none of them rather than answering emptily.
- **Two frontiers.** Finalized measured at **19.6 minutes and 11,678 blocks**
  behind the head — not the ~13 minutes first written here, which is `safe`.
- **Reorgs by parent linkage**, published through the one path. The one absence
  this system can *prove*.
- **Decoding traps, all confirmed in real data**: 123 of 4,362 `Transfer` logs
  carry four topics (ERC-721), each of which would have decoded as a zero-amount
  transfer; per-contract decimals with no default; zero-address issuance.
- **`at_micros` is absent, and `block` is present.** A range fetch cannot know
  per-block times without a call per block, so the time is *recoverable* rather
  than guessed.
- **Backoff on refusal**, found by running it: 15 rate-limit refusals in 40 s
  became 4 in 60 s.

### Still open in this tier

- ~~**`ui_multiplier` (ERC-8056)** and the `instruments` dataset for the
  chain.~~ **Done.** Polled, not evented — 50,000 blocks carry no update log
  under any candidate signature — so `Adapter::reference` declares which
  symbols and how often, and the cursor loop reads them before the first block
  of a pass. NVDA's multiplier is 1.0008; a reverting contract records absent,
  never 1.0.
- ~~**A provider URL as a secret.**~~ **Done.** `rpc_url_var` names a variable
  and there is deliberately no `rpc_url` field; an `Endpoint` prints a public
  URL and withholds a held one; `without_url()` at construction closed five
  sites that would have logged a key. Measured: reqwest's `Display` carries
  the whole URL, path and query.
- ~~**Reorg rows are not yet joined to what they contradict.**~~ **Done**, and
  it needed the cursor to rewind first: without that, the replaced blocks had
  no replacement and the join had nothing to distinguish. `crate::reorg` tests
  block range **and** stream sequence, because after a rewind the same blocks
  appear twice. Derived, never a column — the archive is append-only.

> **Exit, met:** 47,311 transfers across 32,000 blocks and 36,204 transactions,
> rebuilt with 0 unparsed and **0 invented venue times**.

---

## Tier 8 — rh-crypto

*The signing and the poll semantics are done. **The live endpoint has not been
called**, and that is stated rather than implied.*

- **Ed25519 signing** over `api_key + timestamp + path + method + body`, with
  each documented trap refused **by name**: milliseconds (13 digits, not 10, and
  it fails every request), a 64-byte expanded keypair (the seed is its first
  half), a `0x30` prefix (an ASN.1 SEQUENCE, so PKCS#8). Verified against **RFC
  8032 vectors**, because an implementation checked only against its own output
  is a test that a bug and its mirror image agree.
- **Clock discipline acquires a correctness consequence.** The signature expires
  after thirty seconds, so skew is a `401` and not a latency figure — the first
  place in this system where a wrong clock stops capture rather than mislabelling
  it.
- **`GapCause::{PollFailed, Throttled}`, with exact bounds.** On a poll, our own
  action supplies the half a stream is missing, so silence *is* a gap and its
  width is the cadence. Three consecutive failures are **one** gap three
  intervals wide.
- **`best_bid_ask` normalises** to the same `quotes` shape as a pushed `bbo`.

> **Exit, met:** BTC from two venues in one `kind=quotes` query, with `NULL`
> meaning *this venue never states it* — an exchange gives sizes and no spread,
> a broker gives a spread and one quantity.

### Still open in this tier

- ~~**Nothing a user runs could reach any of it.**~~ **Done, 2026-09-24
  (`poll-a-venue`)**: `rh-crypto` was absent from `known()`, `AdapterConfig`
  and `build()`, its only adapter was a test fixture, `run_poll` had no caller
  outside tests — and `boot` sent *every* non-stream transport to the cursor
  loop, so a poll venue would have been captured as a chain. Now it is
  declarable (`poll_secs` required, keys by variable name), `boot` matches the
  transport three ways, and `Capture::run_polled` asks through one venue-free
  signed `GET` (`source/poll.rs`). Proved against a local server: the
  signature **verifies** over the path *with* its query, a `429` is a
  `Throttled` gap, and a polled archive rebuilds with no credential.
  Found on the way: `boot` resolved the adapter with a hard-coded
  `&EnvSecrets`, so under the vault binary a chain provider's URL came from
  the environment rather than the vault — fixed.
- **The live endpoint.** No credentials were obtained and none should be.
  ~~Whether `price` exists, and `/api/v1/` vs `/api/v2/`~~ — **settled from the
  published OpenAPI document** (2026-09-26, `read-the-published-quote-shape`).
  Both paths exist, as different products. v1, the one kept, has `price` as the
  midpoint and no `quantity`. v2 answers `bid` and `ask` only. The spreads are
  percentages. The one open question, whether numbers arrive as strings or JSON
  numbers, is made harmless: the decoder takes either, digits verbatim. The
  first credentialed poll is still what verifies it.
- ~~**The poll loop itself**~~ — **done**: `Capture::run_poll`, with every poll
  archived (including unchanged ones), consecutive failures widening **one**
  gap, and a `429` backing off where an unreachable venue does not. Exercised
  without a network or a credential.

---

## Tier 9 — cereyan

*Done, 2026-09-24, and run rather than only declared* — legacy's lane shipped
saying *"what cannot be verified here is that any flow RUNS."* This one ran
each flow against a copy of the real record before it was called done.

- **`py/flows/`, five flows, each a subprocess call** to a release binary:
  compaction nightly, the tape's projection nightly, the retention *report*
  weekly, the watch hourly, and an unscheduled history rebuild. `cereyan
  check --strict` and the lane's tests run in `check-all.sh`, offline.
- **The four invariants, kept.** The run store is deletable (fixed windows,
  never cursors); the schedule is the retry; the lane holds no credential;
  registration is the exposure boundary, so `galata-retain --delete` is never
  a flow.
- **"Holds no credential" became "passes none."** A job's environment is
  built — four variables — and nothing is inherited, so a token in the
  scheduler's environment cannot reach a tool whatever it holds.
  `check-python-flows.sh` reads the lane's import graph and refuses the
  alternatives; five plants in `test-guards.sh` watch it fail.
- **Departed: the rebuild is no longer the exception to the retry rule.** It
  was, because nobody re-derives a range. With `--replace` (Tier 3) and a
  fixed three-day window, the nightly projection is idempotent — identical
  bytes, measured — so a missed night is re-projected by the next. Only
  `rebuild-one-day`, for history outside the window, retries, and **only on
  exit 1**: the exit taxonomy is read per tool, which pays the debt legacy
  recorded as owed the day retries widened.
- **The watch fails on *nothing to check*.** For the maintenance tools `3` is
  a clean *nothing to do*; for `galata-watch` it is what an empty archive
  looks like when capture has silently stopped.
- **Nothing watches the scheduler.** `galata-watch` watches the *record*: a
  heartbeat is a claim, a closed partition still holding 1,412 segments is a
  fact on disk. It closes the half-made decision from Tier 1, where the status
  surface refused to judge and nothing else did either.
- **Freshness is judged per declared venue** (2026-09-24, `stale-per-venue`).
  It was the newest segment of the whole archive — the freshest venue's — so
  one capture process could die beside another still writing and the watch
  reported clean indefinitely; reproduced before the fix. A declared venue
  that has captured nothing is reported too. Legacy's `Kind::Silence` was per
  subject, which is per venue; the move into this watcher had lost that.

### Still open in this tier

- ~~**A rebuild run by hand while the lane compacts.**~~ **Done** — the
  rebuild holds the archive shared and the tape exclusive, and deletion holds
  both. Found on the way, and worse: `--replace` removed **every venue's**
  rows of a kind and day, because the tape partitions by `kind=/date=` and
  carries venue as a column. Replacement is now per venue — by a label the
  writer states in each segment's footer, not by a statistic — and so are the
  layout check and the bounded reader's bound, which compared one venue's
  sequence against another's (`design/measured.md`).
- ~~**A venue whose endpoint is a secret could not be rebuilt by the lane.**~~
  **Done** — replay builds adapters with `AdapterConfig::for_replay`, which
  takes no secret source and withholds a keyed provider (`Endpoint::Withheld`)
  rather than reading it or falling back to the public node.
  `check-secret-reach.sh` now holds that the four tools which do not connect
  name no secret source. Proved by the nightly flow projecting hyperliquid
  and rh-chain into one tape with `GV_TOKEN` set and the provider variable
  empty in the scheduler's own environment.
- **The service itself.** The README gives the launchd shape; loading it on a
  machine is the operator's step, and the record starts being maintained the
  night it is taken.

---

## Tier 10 — publish

*Done 2026-09-29 19:50Z: `0.1.0` of all four crates, from `4ad9350`.*

- `galata-wire`, `galata-segments`, `galata-broker`, `galata-datawatch` to
  crates.io, MIT, lockstep.
- `galata-segments` could publish **early**, after Tier 0 — it is standalone,
  useful to anyone, and real users would find the cursor API's rough edges
  before the version matters.
- ~~README, docs.rs examples, and the `Adapter`/`Source` traits documented as
  the out-of-tree extension point.~~ **Done**, and writing it found the README
  advertising a `rh-chain` feature that did not exist and **three feature
  combinations that did not build**. `check-feature-matrix.sh` holds nine of
  them now.

---

## Tiers 11 to 15 — the ledger, and what is derived from it

*Written 2026-09-25, from the tower's Portfolio design (positions, risk share,
VaR, a correlation matrix), which has no positions feed to draw from.*

The ledger is account state: what an account holds and what happened to it.
It widens this workspace past market data. Two kinds of fact are involved,
and they call for opposite treatment:

```
  EVENTS  happened once, never change        STATES  true at one moment
  fills, funding paid, liquidations,         perp positions, margin
  transfers in and out of perp margin
  the venue keeps their history              the venue answers only "now"
  → walked back, like candles                → history exists only if taken
```

So **positions over time are a fold of events**, as legacy's `galata-fold`
already argued (*"never a mutable ledger that components write in turn"*), and
a snapshot is the venue's statement to check the fold against, as
`galata-reconcile` did. Legacy built both inside the trading half. Here they
sit under the record, where research, the tower and a later risk layer read
the same fold.

**The ordering follows the rule at the top of this file.** A snapshot not taken
today can never be taken. Fills can be walked back later, up to the venue's
reach. So snapshots come first, before the event walk.

### Tier 11 — accounts

*Done 2026-09-25 (`ledger-accounts-and-snapshots`), with Tier 12: running on
the operator's master since 14:39 UTC, and measured over its first hour
(`design/measured.md`). The shapes it relies on were measured on mainnet
before any code.*

- `[ledger.account.<alias>]` in the vault document: `venue`, `address_var`
  and, on Hyperliquid, `dexes`. **The record knows an account by alias; only
  the vault knows its address.** The address never appears in a path, a
  subject, a log line, a status field or a tape column.
- **An address fingerprint in every segment's footer**, beside the venue
  label. Repointing an alias at another address in the vault would otherwise
  merge two accounts' histories without a trace. A changed fingerprint under
  an alias is refused by name.
- **Hyperliquid sub-accounts are discovered** under each declared master, at
  boot and on a timer. Each is given a stable ordinal (`acct.s1`) on first
  sight, bound to its fingerprint and rebuilt from the record at every boot,
  with no cursor file (the rule `capture/walk.rs` already keeps). The venue's
  sub-account name is a label, because the owner can rename it. A sub-account
  that stops appearing keeps its history and is reported as not seen since.
- **Its own root, `var/ledger`**, with its own permissions and its own
  retention. The raw answers are archived as received (invariant 2), and a
  sub-account listing carries addresses. The root is the boundary.
- **One `galata-ledger` process per venue**, serving every account on it, with
  a token that reads only that venue's variables. Market data is the P0, and
  a ledger defect must not be able to stop capture.

### Tier 12 — snapshots

*Done 2026-09-25, as above. Snapshots every 300 s on the main dex and `xyz`:
864 segments a day, 4.8 weight a minute in the steady state. A gap names its
dex, and consecutive misses nest (the poll lane's rule), found by an outage
test that never touched capture.*

- Perp positions and margin per (account, dex), polled through the existing
  poll lane: a failed poll is a gap one cadence wide, and throttling is its
  own cause.
- **The cadence is declared and its cost stated.** `clearinghouseState` weighs
  2 against 1,200 per minute **per IP**, shared with capture's walk on the
  same machine (legacy `design/datawatch/venues.md`). So the ledger takes a
  declared share of the venue's budget, as `walk_share` does, rather than a
  budget of its own.
- ~~Open: a unified account's equity, and per-dex margin.~~ Both settled
  2026-09-25: equity is recorded as not held where the collateral is spot
  (`unifiedAccount`, `portfolioMargin`), and each HIP-3 dex keeps its own
  margin, measured.

### Tier 13 — events

*Built 2026-09-25 (`ledger-events`). Measured first: the documented
*"10000 most recent fills"* is not the venue's reach — one account held
25,655 fills back to 2023, another had lost every fill before that morning
while its funding ran from 2024. So the reach is judged by evidence (a
funding payment on a position proves a fill before it), recorded as `lost`,
`consistent` or not at all, and never from a count. A `send` can move margin
between dexes, so a ledger update's effect is stated per dex.*

- Fills, funding paid, liquidations and non-funding ledger updates, walked
  back at boot as candles are. Identity comes from content (the fill's id),
  so an overlapping re-fetch is free. The venue's reach is reported, never
  covered over in silence.
- **Every transfer that touches perp margin is recorded**, including those to
  spot, to a vault and between master and sub-account. What happens on the
  other side is out of scope.
- Legacy's reconciler counted 2,944 fill rows where the venue held 1,691
  fills (`measured.md`, 2026-09-03). The fold was idempotent, so no money was
  double-counted, but the dataset recorded rows twice. This tier's dataset
  holds one row per fill, and a test says so.

### Tier 14 — the fold

*Built 2026-09-25 (`ledger-fold`), inside the ledger process rather than as a
cereyan flow: reading transfers back needs the fingerprint key, and the lane
holds no credential. Measured first: every Hyperliquid fill states its
`startPosition` (1,987 checks on real fills, no break), so a book opens at
the venue's own position and a lost fill is found at the fill after it; and
`closedPnl` excludes the fee, contrary to the documentation, within a
rounding relative to notional (≤ 1.31×10⁻⁵ on 779 fills). On those 2,000
fills the fold ran in 0.4 ms with no break and no skew at 2×10⁻⁵.*

- Positions, basis and realised P&L folded from events per account, from an
  anchor: the account's first transfer in, when the walk reaches it, or else
  the first snapshot this ledger took. **Which anchor was used is stated with
  every figure.**
- Checked against each snapshot. Agreement within a declared tolerance is a
  result, and so is skew; both figures are carried. Legacy's
  `galata-reconcile` is the reference: 1,300 lines, and its rules carry over
  unchanged.
- cereyan: **`fold-the-ledger`**, scheduled after the projection, over a
  fixed trailing window with `--replace`. The projection runs hourly since
  2026-09-25; the fold's own cadence is Tier 14's to decide. The lane passes
  no credential, and needs none: the fold reads the record, not the venue.

- **The ledger, projected** (`project-the-ledger`, 2026-09-26): `ledger.tape`
  makes each fold pass write the rows it read (fills, funding payments,
  margin, positions and ledger updates, the last long, per dex moved) as
  typed Parquet under an owner-only root of its own, so a reader
  needs neither the fingerprint key nor a second decoder. It is rewritten
  whole per pass because the ledger is hundreds of rows, not millions.

### Tier 15 — derived statistics

*Built 2026-09-25 (`derive-statistics`) as a library and `galata-derive`,
with no schedule and nothing stored. Each bucket's closing bar makes a
return two real closes one bucket apart; a first rule that dropped returns
across recorded gaps dropped every one of the Portfolio design's window, whose
candles the venue had handed back after a 32.6 h outage. On that window every
figure has n = 65 and a backfilled share of 1.00, and the intervals show
BTC/GOLD's typed 0.11 was noise ([−0.40, 0.09]).*

- A grid of returns aligned across instruments: a return spanning a `gaps`
  row is dropped, never interpolated, and candles the venue backfilled are
  flagged. Every ρ, σ and β carries its n, its window, its backfilled share
  and the tape bound it was computed at. Legacy's `galata-statistics` (1,887
  lines, polars) is the reference, including its rule that a horizon admits
  only bars whose interval divides its bucket.
- The screen computes on request from the tape first, the way the tower folds
  candles. **`derive-the-closed-days`** becomes a cereyan flow only when
  something other than the screen needs stored statistics: the fold's own
  history, or research. *That happened 2026-09-28: see Tier 16. The stored
  figures are model-based signals, and this tier's `derive` stays as their
  equal-weight check.*
- The xyz instruments were measured continuous on 2026-09-20, so no session
  mask is needed for today's universe. The grid still takes one, for the first
  instrument that closes.
- **The live hours were missing, and backfill said nothing — 2026-09-25**
  (`heard-at-the-close`, `settle-the-live-bars`). Hyperliquid's candle stream
  never sends a bar final and the walk ran only at boot, so a running capture
  held forming rows and no closes: 11 BTC finals in 15 live hours, n = 0 on a
  derivation over them. A candle is now final by its receipt against the
  venue's stated close (the walk's open bar is forming); backfill is judged by
  a forming row heard within one width of the close; and
  `capture.settle_secs` asks for the bars closed while running through the
  fill queue. **Off until the operator writes the key**, after rebuilding every
  binary that reads the document.

The tower's Portfolio view reads Tiers 11–15 as they land. Until Tier 12 its
positions are the viewer's own inputs. The risk arithmetic (risk share, VaR,
shocks) stays in the screen: it is a model over the fold and the statistics,
not a record.

---

## Tier 16 — market-data signals

*Decided 2026-09-28 in an exploration with the operator. Not built. This is
Tier 15's trigger: stored statistics now have readers other than the screen,
namely the book and portfolio risk manager, individual algos, and research's
historical studies.*

A **market-data signal** is a number computed from market data: a function
over ticks or bars, run on a schedule and **never near real time**. It says
nothing about what to do. That is a trading signal, which comes later and
reads this one (legacy `design/datasignal/datasignal.md`, *the distinction
this component exists inside*).

The first signal is **a variance-covariance matrix over every subscribed
instrument**, per horizon.

| | Decided |
|---|---|
| where | `py/signals`, a second uv project beside `py/flows`, with its own import guard. `py/flows` stays thin: `check-python-flows.sh` is unchanged |
| cadence | a cereyan flow, every 30 min by default, holding `galata-record` like the other writers |
| horizons | 5m · 30m · 1h · 4h · 1d · 1w. 1w is weekly returns over an expanding sample, as much as the tape holds |
| output | Parquet, **a tape dataset `kind=signals`**, append-only. A row is appended only when a new bucket of its horizon closes. *Latest* is the newest `computed_at`, a query and never a rewritten file. The latest view carries `checked_at`, so an unchanged figure reads differently from a dead flow |
| σ and ρ | **One fit, consistent by construction:** a two-step DCC (Engle 2002). Step 1 is the declared GARCH-family model per instrument (Student-t), and its filtered σ standardises the returns. Step 2 is DCC by Gaussian QML on those z. Σ = D·R·D, with D from each model's own h-step forecast and R from DCC's. One refit clock and one `fitted_through` per matrix. Refits are slow; each 30-min run filters new bars with fixed parameters |
| model | **GJR-t where galata-research's study supports it.** A horizon's config names the model and the study cell behind it |
| 1d, 1w today | **Fixed-parameter EWMA**, σ and ρ from one λ, labelled `fitted = false`. The joint sample starts at CL's listing (2026-01-06): 265 daily and 37 weekly returns, against `min_obs = 500`. 1d moves to a fitted model by a config change once CL reaches 500 days, around May 2027 |
| gatekeeping | floors and intervals on **n_eff = (Σw)²/Σw²**, not n: a weighted figure rests on fewer returns than its window holds. Below the floor a cell is `Absent`, naming the instrument and count, as Tier 15 does |
| lineage | on every row: `asof`, `computed_at`, model and parameters, `fitted_through`, n_eff, the galata-research SHA, and the run id |
| readers | the tower reads `kind=signals` as it reads market data; research reads its history point-in-time, joining on `computed_at` |
| cross-check | Tier 15's `derive` stays. Its long-sample close-to-close ρ is the independent check on DCC's R̄, which lets a Python defect show up against Rust |

**Legacy's objection is overruled, on the record.** Legacy excluded EWMA and
GARCH from the risk derive step: *"a model that quietly reweights it is the
opposite of a review that exists to make choices explicit"*
(`legacy/galata-legacy/design/tower/econometrics.md`). Here the reweighting is
declared per horizon, named on every row, and it is the operator's choice.
The equal-weight ρ remains available from `derive`.

**The tape changes this needs.** Each is small, and each sits where the tape
is most carefully guarded:

- **`--replace` must plan over the kinds it projects, not the whole tape.**
  Today it reads every segment's venue and source-day labels
  (`tape/rebuild.rs`, *"the whole tape, not the partitions this run
  writes"*). A signals segment would make the hourly projection fail on
  `UnknownVenue` or `UnknownSource`. Or, if it were labelled like market
  data, the projection would delete it. This is the one change that breaks
  production if it is missed.
- **`Kind::Signals` in `galata-wire`**, or `layout::check` reports
  `UnknownDataset`. It must land before the Tier 10 publish, or the publish
  waits for it.
- **Floats are allowed in signals only, structurally.** `no_price_is_a_float`
  keeps asserting over `projected_kinds()`, and `Signals` is not projected.
  The signals schema is an Arrow schema in the tape module, never a
  `galata-wire` struct with `f64` fields: `check-no-float-money.sh` rule 1
  holds unchanged.
- **Retention never reaches signals.** It is excluded from `tape_days`. A
  signal's history is research's time series and cannot be recomputed.
- **One schema, two languages.** Python writes it, and Rust and research read
  it. A fixture segment written by `py/signals` is read in a Rust test through
  `tape::Reader` and passes `layout::check`, so drift fails the build. The
  Python writer follows `galata-segments`' naming, atomic rename and labels.
- **Invariant 8 is amended**, below: the tape becomes a cache of the archive
  plus one computed record.

**Depends on** galata-research's `add-dcc` (its roadmap item 25): the DCC,
a shared-refit multivariate walk-forward, and the fixed-λ EWMA path.
`py/signals` pins galata-research by SHA.

**The store exists — 2026-09-28** (`a-home-for-signals-on-the-tape`).
`Kind::Signals` (market-addressed), `galata_datawatch::signals` (schema, labels,
writer), `--replace` scoped to the projected datasets, the layout check per
writer, and a retention family with no horizon. The float guard's exemption is
by location and stated in the script.

**Signals are computed — 2026-09-28** (`derive-the-signals`). `py/signals`
computes (`galata-signals varcov`, galata-research pinned by commit), and
`galata-signals-commit` checks the hand-off against the schema and writes it.
The flow `derive-the-signals` runs both at :15 and :45. The package sits under
`py/signals/_src/`, because `cereyan serve py` imports every module under
`py/` except underscored directories. **`checked_at` is dropped:** a row is
appended when its bar closes, so a figure is stale when
`now > asof + width + 30 min`, which a reader computes. A 1w figure four days
old is current. First run on the record: 216 rows in about 100 s. **Still to
build:** the tower's reader.

**Derived from the matrix — 2026-09-28** (`derive-from-the-matrix`). Each
run also writes, from the same fit and at the same asof:
- `beta` to BTC with its idiosyncratic share (Engle 2016, Eq. 3, one regressor);
- `absorption` with n = 1 (Kritzman et al. 2011: n ≈ N/5), on Σ as the paper
  does and on R, which on this mixed universe measures co-movement rather
  than which instrument is most volatile;
- `surprise`: the last bar against the Σ forecast before it (Mahalanobis,
  its χ²₆ percentile, and Kinlaw and Turkington's magnitude and correlation
  surprise);
- `turbulence`: Kritzman and Li's historical form, ranked in its own sample.

First run on the record: 324 rows. At 1d, β against BTC is ETH 1.05,
HYPE 0.99, XYZ100 0.25, GOLD 0.19 and CL −0.38, and the correlation
absorption ratio is 0.61.

**Funding carry — 2026-09-28** (`derive-the-carry`). `galata-signals carry`
writes one row set per closed hour, per instrument:
- the settled carry over 24h, 7d and 30d (× 8,760), and its excess over the
  dex's interest-only baseline (declared: main 0.00125%/h, xyz 0.000625%/h,
  the deployer's multiplier of 0.5 inferred on 2026-09-28);
- the 7-day z-score against the 90 daily means before it, the shares of
  positive and at-baseline hours, and carry over hourly volatility;
- the live rate as a **nowcast**, never averaged into carry.

A trailing figure is absent under 90% settled coverage, naming the last
settled hour. On its first run every settled figure was absent ("covers 0 of
24 hours; the last settled hour is 2026-09-25T06:00") because the funding walk
was off, so the signal stated that the walk was off. The walk has been on
since 2026-09-29 19:29Z (`pace-by-the-venue-weight`). The flow runs
`varcov` then `carry`, and one refusal does not stop the other.

**Jumps — 2026-09-28** (`derive-the-jumps`). `galata-signals jumps`, at each
new 5m close, per instrument:
- the last bar's Lee–Mykland statistic and flag (`gr.jumps`, K = 270, Gumbel
  α = 1%, hour-of-day periodicity fitted before the window);
- over 24 hours, the flagged bars by sign, Huang and Tauchen's jump share with
  its ratio z, and the signed jump variance shares;
- a fixed-parameter Hawkes intensity (τ 6 h) by sign.

On the record (5m from 1m, 6 days of periodicity fit) it flags **4 to 8 bars a
day** per instrument. The crypto literature finds about one jump a week at the
daily level (Scaillet et al. 2020), and finds a 1% rule permissive. Read the
counts as flags, not as jump days; FDR is the alternative when that matters.
GOLD's 24-hour figures are absent: 121 traded 5m bars a day, under 259.

**The signals lane back in its container — 2026-12-01**
(`containerise-the-signals-lane`). `derive-the-signals` and the daily
reference update run in `galata-flows` again, after five days set aside
(`containerise-host-services`, P14). galata-research, private and pinned by
commit, enters the image from a git bundle of that commit, taken from the local
checkout, with no secret; the image keeps only the installed package. The
signals lane runs every calculator but `varcov` and `backtest`: the covariance's
one writer stays `derive-the-covariance`. The reference store and the signals'
state are mounted read-write.

**Jump risk — 2026-12-01, retired 2026-12-12** (`add-jump-risk-signal`). A
calculator of `galata-signals`, at each new 5m close, for BTC and ETH and
each of the next 72 hours: `p_jump_clock` (model K) and `p_jump` (model E), galata-research's
registered jump hazard (`forecast-jump-risk`), declared as its verdict allowed.
C1 and C2 held on both (Holm p < 1e-11); C3 and the sizes did not; the xyz perps
were not decidable. On a copy of the record its highest BTC hour was the
jobs report of 2026-12-04 (0.30 against the clock's 0.17), its median 0.06. The
level runs about 25% high on BTC: a trailing intercept is a registration to come.

**Jump risk and the reference update retired — 2026-12-12**
(`consolidate-market-data-fetch`). The algo that was the signal's one reader no
longer reads it, so the calculator is removed, and with it the lane's daily fetch into
galata-research's reference store, that store's mount and its backup job. No
scheduled process reads or writes a reference store. Historical data is
fetched by hand with `galata-history`, into `~/marketdata`.

**Every signal in Rust, and no research library in production — 2026-12-13**
(`port-ten-signals-to-rust`, `port-realvol-to-rust`,
`retire-galata-research-from-production`). `galata-quant-signals` computes and
commits every signal, `realvol` the last to move, so `derive-the-signals` runs
no Python calculator and no commit step. The flows image no longer builds
`py/signals`' environment or installs galata-research, and building it needs
no galata-research checkout or bundle. `py/signals` stays in the repository as
a development oracle, run from a developer's environment: the comparison of the
two writers and the Rust tests' fixtures read what it writes.
`check-no-research-in-lane.sh` holds the rule.

**Liquidity — 2026-09-28** (`derive-the-liquidity`). `galata-signals
liquidity`, per closed hour and instrument:
- the time-weighted quoted spread and touch depth (median and 10th
  percentile), with crossed and locked states dropped and 48 valid minutes
  required;
- the effective spread, volume- and equal-weighted, and the price impact at
  5 s, never reading past the asof;
- Amihud over 24 hours;
- a robust z of the log spread against the signal's own stored week, which
  builds for three days before it has a figure.

On the record (06:00 hour): BTC quoted 0.134 bps (the library measured 0.12),
effective 1.2–6.3 bps across the six, BTC touch depth $125k median and $242 at
the 10th percentile. That completes the signals this tier listed.

**The basis — 2026-09-28** (`derive-the-basis`, the operator's next signals).
`galata-signals basis`, each closed hour, per instrument, from the tape's
marks (about one a second since 2026-09-20): the venue's premium,
time-weighted and winsorised, with its median; mark against oracle; the open
interest's log change and dollars; a robust z of the premium against 30 stored
days, on the main dex only. The xyz oracle follows the venue's own book
outside the underlying's hours (trade.xyz docs), so its premium has no
history to be unusual against. For the hour to 17:00: BTC −1.7 bps, GOLD
+5.3, CL −4.5 with open interest up 17% in the hour.

**The order flow — 2026-09-28** (`derive-the-order-flow`). `galata-signals
flow`, each closed hour, per instrument: Cont, Kukanov and Stoikov's
order-flow imbalance over 10-s buckets (galata-research `liquidity.ofi`), its
slope and R² on the mid's return (`liquidity.impact`), the trade imbalance and
its R², and the queue imbalance, time-weighted. For the hour to 18:00 the
book's flow explained 35–65% of the 10-s moves and the trades' 2–18%, as in
equities (Cont et al. 2014) rather than on BitMEX in 2017 (Silantyev 2019).

**The realized moments — 2026-09-28** (`derive-the-moments`). `galata-signals
moments`, each closed UTC day, per instrument, from 5-minute log returns:
Amaya, Christoffersen, Jacobs and Vasquez's (2015) realized volatility,
skewness and kurtosis (galata-research `timeseries.realized_moments`), and
their 7-day means. N counts only the returns there, so a session instrument's
closed hours and reopening jump do not enter. For Sunday 2026-09-27: crypto
skew −0.2 to −0.6, XYZ100 −3.95 with a kurtosis of 45 while its oracle
followed the venue's own book, GOLD absent with 31 whole bars.

**The cascades — 2026-09-29** (`derive-the-cascades`, the operator's next
signals). `galata-signals cascade`, each closed hour, per instrument: minutes
whose mark return and open-interest change are both extreme (robust z ≤ −4
against the day before; up-move for a short squeeze), clustered into events
that each close 1% of open interest, sized as an upper bound. Hyperliquid
flags liquidations only per address, so, as the cascade studies do, it
observes their consequences. Over 09-25 to 09-28: 5 events, all on the xyz
perps, none on BTC, ETH or HYPE.

**Waiting for the tape — 2026-09-29** (`wait-for-the-tape`). A period is
computed only when the tape holds it whole: at :15 the tape ends at the
previous :40, so every hourly calculator had been computing the hour to :00
from 40 minutes (`basis` absent every hour since the deploy). They now bound
their asof by the tape's newest receipt time, so the :45 run computes the hour
whole.

**The lead-lag — 2026-09-29** (`derive-the-lead-lag`). `galata-signals
leadlag`, each whole hour, BTC against each other instrument: the shifted
Hayashi–Yoshida correlation of mid prices (`gr.leadlag.lead_lag`) to ±30 s.
Over 13 whole hours every instrument peaked one block (−100 ms) *ahead* of
BTC with an LLR below 1: at the resolution limit, unexplained, and flagged
`within_one_block`. The lead that matters, Binance over Hyperliquid, needs a
second venue.
**Explained 2026-09-29** (`resolve-the-block`). About 80% of each
instrument's update stamps are one of BTC's, and with tied stamps
Hayashi–Yoshida at exactly 0 pairs each interval only with its twin, while
any shift also takes in the adjacent block: ETH's ρ was 0.24 at 0 and 0.40
at −25 ms. A simulation with no lead on a shared 84 ms grid is flat within a
block. With 0 and then ±100 ms on the grid, the peak fell to −100 ms: the
notch. The grid now holds ±1 ms. A peak within a block, or beyond one by less
than 2/√n over the block's best, reads 0 (flagged `within_one_block` or
`indistinct`). `rho_btc_first`, `rho_other_first` and `block_asymmetry`
state the one-block ordering. On two hours of the record every instrument
reads 0, and the asymmetry is −0.03 to +0.01.

**The activity — 2026-09-29** (`derive-the-activity`). `galata-signals
activity`, each whole hour, per instrument: notional, trade count and average
size; their robust z and the notional's rank against the same hour of day on
the same kind of day over 28 stored days; the share of notional in trades above
the previous day's p95 size. For the hour to 01:00, 31–59% of each
instrument's notional was in those large trades.

**The tail — 2026-09-29** (`derive-the-tail`). Each fitted horizon's next-bar
VaR 99%, VaR 97.5% and ES 97.5% per instrument by filtered historical
simulation (the walk's σ̂ₜ₊₁ and a year of the margins' ẑ, at least 1,000).
At 1h on 2026-09-29: BTC VaR99 1.26%, ES97.5 1.34%; CL 2.25% and 2.35%.
Backtests (Kupiec, Christoffersen, Acerbi–Székely) wait for the stored series.

**The backtest — 2026-09-29** (`backtest-the-tail`). `galata-signals
backtest`, each closed day, per fitted horizon and instrument: the last 90
days of stored `tail` rows against the bars they forecast. At 97.5% it gives
the hit rate, Kupiec, conditional coverage, DQ and Acerbi–Székely's Z2 for
the ES; at 99% the hit rate, Kupiec and conditional coverage. It is absent
until 250 forecasts are stored.

**The volatility forecast — 2026-09-29** (`forecast-the-volatility`, the
operator's "more signals"). `galata-signals realvol`, each closed UTC day: HARQ
on each instrument's daily realized variance from hourly bars (whole days
since 2026-03-01, 211 of them), `sigma_1d` and `sigma_7d`, the day's
realized σ, `vol_term`, and the last 60 days' out-of-sample QLIKE of HARQ,
yesterday's RV and the 30-day mean. On the record to 29 September HARQ's loss
was 0.46–0.81, yesterday's RV's 0.70–2.50 and the 30-day mean's 0.52–0.82
(better than HARQ on CL alone); HAR's was within 0.04 of HARQ's. The choice of
HARQ rests on galata-research's item 24 (1d, BTC and ETH, 2020–2026).
SHAR (Patton and Sheppard 2015: bad volatility forecasts more than good) was
compared on the same 60 days × 6 instruments and does not separate either:
pooled QLIKE SHAR − HARQ +0.008 (t 0.7), HAR − HARQ −0.0002 (t −0.02). Live
from the lane's 05:15 run on 2026-09-29.

**Considered and not built — 2026-09-29** (the operator's "more signals").
Each was measured before being written, and neither earned a signal:

- **VPIN** (Easley, López de Prado and O'Hara 2012). Andersen and Bondarenko
  (2014) find it predicts volatility only through bulk-volume classification
  errors, and not at all once trading intensity is controlled for. The tape's
  trades carry the true aggressor side, so the classification error is gone.
  On the record's ~88 hours per instrument, VPIN (50 volume buckets a day,
  over 50) gave next-hour |return| no positive incremental power beside the
  hour's volume and |return| on any instrument: BTC t −2.55, the other five
  within ±1.2. The hour's volume did predict it (t 2.0–3.1 on five). A 2026
  Bitcoin study (Research in International Business and Finance 81) finds
  VPIN predicts jumps; with nine days of trades, that cannot be tested yet.
- **Time-series momentum** (Liu and Tsyvinski 2021: 1–4 weeks). On Binance's
  BTC and ETH daily closes 2020–2026 (`gr.reference`, 350 non-overlapping
  weeks), 7-day momentum is absent (t 0.43, −0.48). 28-day momentum's sign
  strategy is marginal (t 2.06, 2.35) and decaying: BTC earned +2.02% a week
  in the first third of the sample and +0.12% in the last. With six cells
  tested, that is not a signal to store as if it predicted.

**The xyz sessions — 2026-09-29** (`tag-the-sessions`, `keep-to-the-session`,
the operator's choice). trade.xyz's oracle follows CME Globex hours (Sunday
18:00 to Friday 17:00 New York, less the daily 17:00–18:00 break and the
futures holidays), and the venue's own book outside them. The recorded data
carries no session flag, so `sessions.py` encodes the documented hours and
takes only the closures from the CMES calendar, whose sessions have no daily
break. `basis` stores each xyz hour's `external_share` and takes the premium z
for an hour wholly in session, against the stored hours that were too.
`moments` keeps an xyz return only when both its bars are in session: the
jump at Sunday's reopen held 93% of XYZ100's Σr⁴ on 27 September (kurtosis
45; 7.2 on Monday without it). Left as they are, on purpose: `jumps` (the
reopen is a real discontinuity of the perp), `varcov` (a position's weekend
risk is the perp's own), and `cascade`. Of its 5 events replayed over 94
hours, 2 fell after Friday's close, where a thin book can force real closures.

**Still open:**
- ~~the default model for fitted horizons the study never decided (1h, 30m,
  5m, and every xyz instrument). Proposed: GARCH-t, deseasonalised below 4h,
  which is the study's own baseline;~~ **Decided 2026-09-28 by the operator**
  (`declare-constant-correlation`). The margins are as proposed. The correlation
  is **constant (CCC)** at 5m, 1h and 4h. The registered study preferred DCC
  on BTC/ETH/HYPE at 4h (Holm p 1e-6). On the six declared instruments,
  measured descriptively, no horizon distinguishes the two: QLIKE DCC − CCC is
  +0.155 at 4h (p 0.34), +0.020 at 1h (p 0.74) and −0.030 at 5m (p 0.30).
  The cost is a correlation that cannot rise in a crisis until the next refit;
  `surprise` and `turbulence` still register such an episode, and so does
  **`constancy`** (`test-the-constant-correlation`, 2026-09-28): Engle and
  Sheppard's test of constant correlation over each fitted horizon's last 30
  days, White-robust because ν̂ ≈ 3. On a copy of the record: 4h p 0.59, 1h
  0.13, 5m 0.03 (its whole 1,477-return sample). Its power is about 5% against
  dynamics as faint as the DCC fitted here (a ≈ 0.005), and 0.68 against a
  correlation that moved 0.6 → 0.2 over the last 180 bars. **`monitor`**
  (`monitor-the-correlation`, the operator's choice) is the sequential
  version: Wied and Galeano's (2013) monitor over calendar epochs (5m 7 days,
  1h 30, 4h 90), with the epoch before as the baseline and every pair at
  α/15. Its false alarms are bounded per epoch: 5.7% measured at m = 720, and
  13% at m = 250, hence a floor of 500. On a clone of the record the 4h ratio
  was 0.48 and the 1h 0.98, both under the boundary, and 5m alarmed on
  BTC|GOLD;
- the next signals. From the matrix almost free: β to BTC, the absorption
  ratio, turbulence. Independent of it: funding carry, jump flags,
  liquidity. Each gets its own change once the store exists. **All built**
  (see above).

**The cross-check — 2026-09-28** (`check-the-correlation-target`). The table
above decided that `derive`'s ρ checks DCC's R̄; now it does. `varcov` stores
`correlation_target` (R̄: Q̄ normalised, or cDCC's S̃) per pair on fitted
horizons, and `galata-watch` runs `derive` over each newest fit's window and
reports a pair whose |atanh R̄ − atanh ρ| exceeds
`[watch] max_correlation_target_gap`. It has no default. Measured on a copy of
the record:

| | 5m | 1h | 4h |
|---|---|---|---|
| returns | 1,477 | 5,064 | 1,587 |
| worst Fisher-z gap | 0.038 (BTC\|GOLD) | 0.041 (CL\|XYZ100) | 0.076 (ETH\|HYPE) |

`derive`'s ρ equals the calculator's joint-sample Pearson to within 0.002, so
the gap is the model's reweighting, not the two codes. The config suggests 0.15.
A swap of two pairs with similar ρ stays inside it.

---

## Tier 17 — derive-xyz, and instruments that expire

*Built 2026-11-24, not deployed. The argument is
[`planning/add-derive-options-venue.md`](../planning/add-derive-options-venue.md).*

Options on Derive, from public data: a set of up to 50 named options, each
leaving the set at the hour the venue states, with the `option_pricing`
dataset for the venue's own implied volatility and greeks. The tier is here,
after signals, because nothing before it depends on it and it depends on
nothing unbuilt; the mechanism it adds, an instrument leaving a running set,
is venue-agnostic and is what the programme's ticker-set change will reuse.

## Rough scale

Grounded in legacy's own line counts, `src` only, tests excluded.

```
  Tier 0   wire (trimmed) 1,200 · segments 1,400                  ~2,600
  Tier 1   record 900 · venue 750 · source 400 · ingest 700
           capture 2,900 · hyperliquid 1,800 · config 1,500       ~8,950
  Tier 2   dex 200 · hours/sessions/clipping 700                    ~900
  Tier 3   tape 1,400 · rebuild 400 · reader 950 · retain 500
           bins 500                                               ~3,750
  Tier 4   broker 1,100                                           ~1,100
  Tier 5   vault sources 600                                        ~600
  Tier 6   tower server 1,500 · UI repoint                        ~1,500
  Tier 7   rh-chain 1,800                                         ~1,800
  Tier 8   rh-crypto 900                                            ~900
  ────────────────────────────────────────────────────────────────────────
                                                                 ~22,000
```

Legacy's equivalent slice is about 27,000 lines of `src` and 8,400 of tests, so
this is the same system minus the parts that belong to a trading stack, plus
three things it never had: the transport split, sessions, and two non-WebSocket
venues.

The ledger tiers take back three of those trading-stack parts, the read-only
ones. Legacy's references are `fold` 837, `reconcile` 1,300 and `statistics`
1,887 lines. Tiers 11–13 have no legacy equivalent to count, so no line
estimate is given for them.

---

## The invariants every tier inherits

1. **Archive before normalise, one path** — one function, a build check forbids
   a second caller.
2. **The record is verbatim, including failures** — the bytes stay in the main
   segment; the failure row names them by `seq`.
3. **Gaps are events, never absences** — dated from the last durable receipt,
   never inferred from silence. On-chain, *provable*.
4. **Level-triggered everywhere** — converge toward a declared set; status is a
   full snapshot on a timer.
5. **Reports, never judges** — no field says whether a number is bad.
6. **Rename is the commit**, and the filename carries the durability fact.
7. **The loop owns the clock** — and with signed requests, that is correctness,
   not only testability.
8. **The archive is a record; the tape is a cache** — which is what licenses the
   tape to collapse identical poll states while the archive keeps every one.
   *One exception, from Tier 16:* `kind=signals` is computed, not projected.
   It is a record that lives only on the tape. No rebuild reads it, replaces
   it or expires it, and it is the only dataset that may hold floats.

*Tests are named after the claim they defend. A test called `test_ingest_ok` can
survive the deletion of the invariant it was written for; one called
`a_rotation_publishes_no_gap` cannot.*
