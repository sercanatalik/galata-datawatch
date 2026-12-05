# Crates and binaries

The README's [This repository](../README.md#this-repository) maps all
fourteen crates by layer. This page holds the detail on the four published
crates, and every binary the workspace builds.

## The published crates

| Crate | Holds | Links |
|---|---|---|
| [`galata-wire`](../crates/galata-wire) | the vocabulary: `Envelope`, `Event`, `Kind`, `Series`, `Ticker`, `Num` | `serde` only |
| [`galata-broker`](../crates/galata-broker) | `Publisher`/`Subscriber`, subjects, identities and grants, the NATS implementation | `galata-wire` |
| [`galata-segments`](../crates/galata-segments) | durable Parquet segments: write, sync, rename, compact | `arrow`, `parquet` |
| [`galata-datawatch`](../crates/galata-datawatch) | the record, the venue seam, the capture loop, the tape, the operator binaries | all three |

`galata-wire` states two things about an account's money and its
liquidations, both as the venue states them:

- **`LedgerUpdate::direction`** says whether a movement went into or out of
  the account (`Direction::In`, `Direction::Out`), wherever the venue's answer
  says which. Absent means not known, never assumed, and `amount` stays
  unsigned. A row serialised before the field reads back with none.
- **`Event::Liquidation`**, in the `liquidations` kind, is one part of a
  liquidation: `LiquidationPhase::Opened` when the venue opens one and charges
  its fee, and `LiquidationPhase::Taken` for each share or position taken,
  with the positions and collateral taken as `LiquidationEntry` rows whose
  `amount` is the signed change in the account's balance. It names no party.
  It is an event kind, published once, not state.

See [The account ledger](account-ledger.md).

`galata-segments` reads a segment two ways. The whole reads (`read_segment`,
`read_segment_range`, `Segment::read_where`) return every batch at once and
are right for files that are small by construction. The streamed reads
(`stream_segment`, `stream_segment_range`, `Segment::pieces`) return the same
rows in the same order a piece of at most `BATCH_BYTES` (8 MiB decoded) at a
time, and are what the record's replay, compaction and the restore test use.
Its writer closes a row group at `MAX_ROW_GROUP_ROWS` (16,384) rows or
`ROW_GROUP_BYTES` (32 MiB decoded), whichever comes first. See
[Storage and the tape](storage-and-tape.md#what-a-write-and-a-read-hold).

A segment's footer can state labels (`SegmentWriter::create_labelled`), read
back one by key (`label`, `Segment::label`) or all at once (`labels`,
`Segment::labels`).

- **Compaction carries them.** `compact_partition`, `compact_closed` and
  `compact_closed_hours` state the inputs' labels in the segment they write.
  A set whose inputs state different labels is left unmerged and named in
  `Compacted::left`, and the run goes on.
- **`relabel(path, labels, codec)`** rewrites one segment under its own name
  so that it states exactly the labels given, a bounded piece at a time, and
  returns its rows.
  - Right for a segment a tool rewrote without its labels, when the caller
    has them from somewhere that still states them, such as the partition's
    other segments.
  - Wrong for changing whose rows a segment holds. The rows were recorded
    for one owner, and a reader takes the label as fact.

See [Storage and the tape](storage-and-tape.md#what-a-segment-states-about-itself).

A downstream process that only needs to *hear* market data takes the first
two, and links no columnar format:

```toml
galata-wire   = "0.1"
galata-broker = "0.1"
```

`crates/galata-datawatch-vault` is unpublished. It keeps the
vault integration in the workspace so that a guard can prove the four
published crates link none of it.

`crates/galata-book`, also unpublished, holds the rules the services share:
what a holding is a holding of (its risk factor, leg and units, through the
committed `[risk_assets]` table), a Hyperliquid spot pair named by its token,
and how fills become positions, in exact decimals. galata-risk, galata-markets
and galata-paper use it, and galata-quant's `valuation` for the arithmetic of
value (`consolidate-valuation`).

## Binaries

| Binary | Purpose |
|---|---|
| `galata-datawatch` | capture one venue, with configuration from a file |
| `galata-datawatch-vault` | the same, with configuration and secrets fetched from galata-vault at boot |
| `galata-ledger-vault` | `galata-ledger`, configured from a vault document |
| `galata-token-expiry` | say when this service's vault token expires, and what that means now |
| `galata-ledger` | record one venue's declared accounts: margin, positions, balances, borrowing and history ([The account ledger](account-ledger.md#the-account-ledger)) |
| `galata-session-key` | make a Derive session key, its private half to a pipe only (`scripts/make-derive-session-key.sh` hands it to the vault); behind `derive-xyz` |
| `galata-tape-rebuild` | project the archive into the tape; `--replace` rebuilds a venue's range |
| `galata-compact` | merge the small segments of closed days, and with `--closed-hours` of today's closed hours (never the open hour) |
| `galata-watch` | judge the record's freshness and completeness, per venue |
| `galata-derive` | statistics derived from the tape, printed as JSON: the inspection tool for `galata_datawatch::derive` |
| `galata-retain` | report, and optionally delete, what a retention horizon would expire |
| `galata-signals-commit` | check one run of computed signals against the dataset's schema and write it to the tape |
| `galata-risk` | measure the whole book across every venue from galata-markets with galata-quant (1-day VaR 99%, gross, each factor's share), counting perpetuals, options by their delta, and spot balances and collateral named through the committed `[risk_assets]`; state each factor's basis breakdown (spot, perp, options, net) and, beside the VaR, the options' gamma loss at 99% and vega loss at the overlay's `[risk] vega_shock_points` (default 5); evaluate the owner's three limits from the overlay's `[risk]`, and publish schema 2 to `risk.>`; state each strategy's VaR alone and share of the book's, and measure each paper account as a book of its own under `risk.paper.<alias>.figures`, never in the book's (`add-strategy-risk`); `--print-once` measures once with no bus (`add-risk-controls`, `extend-book-risk`) |
| `galata-quant-signals` | compute `varcov`'s EWMA horizons (30m, 1d, 1w) and what is derived from their Σ with [galata-quant](https://github.com/sercanatalik/galata-quant), and write them to the tape; refuses a run already there |
| `galata-bus` | the broker's process: applies the stream table once the server answers, and is `nats-server` meanwhile |
| `galata-margin` | advise where to place an option on Derive and its perpetual hedge, and what each placement costs against the owner's book ([Margin advice](margin-advice.md#margin-advice)); acts on nothing |
| `galata-paper` | execute paper orders against the bus's market data and publish each paper account as `accounts.paper.<alias>.<kind>` ([Paper trading](paper-trading.md#paper-trading)); reaches no venue |
| `galata-markets` | the one HTTP door: tape, candles, prices, instruments, accounts, risk, signals, the watchlist, strategies, paper orders and the algos' records ([galata-markets](galata-markets.md)) |
| `galata-exec` | the one process that holds a venue trading key: signs algos' orders for sub-accounts only ([Real orders](execution.md)) |
| `galata-exec-guard` | cancels every open order on the accounts galata-exec trades while its heartbeat is stale; signs with an API wallet of its own, and only cancels |
| `galata-backup` | the backup host's live copy of the broker's authoritative state ([The state folder and backups](state-and-backups.md)) |
| `galata-backup-run` | one backup (`records`, `market` or `reference`) to the backup host's append-only rest-server |
| `galata-restore-test` | the weekly restore test: restores into a scratch folder, reads the ledger record, rebuilds the buckets and one day's tape |

`galata-algo` builds no binary. It is the runner as a library: a private
repository registers its algos by name and hands them to it, and runs one
algo per process, one process per container.
