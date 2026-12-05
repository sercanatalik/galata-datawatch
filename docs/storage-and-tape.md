# Storage and the tape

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
[`galata-segments`](../crates/galata-segments/README.md).

A tape segment holds one venue's rows from one receipt day, as its footer
labels `galata.venue` and `galata.source_day` state; a replacing rebuild
removes segments by those labels. Capture's history walk re-files every old
date's candles on each receipt day, so the night's projection run merges each
venue's candle segments received more than a week ago into one per partition
(`galata-compact --tape-receipt-days`). A merged segment also states its last
receipt day in `galata.source_day_last`; a rebuild replaces it only with all
of its days, and refuses a range that holds some of them.

### What a write and a read hold

A segment is written in row groups, and a row group is closed at whichever
of two bounds it reaches first:

| Bound | Value | What it is for |
|---|---|---|
| `MAX_ROW_GROUP_ROWS` | 16,384 rows | A range read decodes a few groups of a day, not the day. This is the bound that closes every group of short rows: quotes, trades, transfers. |
| `ROW_GROUP_BYTES` | 32 MiB, decoded | A group of wide rows stays a size any process here can hold. It is counted as a reader will hold the rows, not as they are stored: a day of order-history answers is 829 MB decoded and 33 MB on disk. |

A row larger than the byte bound is a row group of its own. Datasets whose
groups are under 32 MiB at 16,384 rows are written exactly as they were
before the byte bound existed. A day of Hyperliquid quotes is 551 groups of
2.6 MiB either way (`design/measured.md`, 2026-12-05).

There are two ways to read a segment back:

| Read | Returns | Holds | Right for |
|---|---|---|---|
| `read_segment`, `read_segment_range`, `Segment::read_where` | every batch at once | the segment, or the row groups a range selects | the tape, a projection, a flush of seconds: files small by construction |
| `stream_segment`, `stream_segment_range` | the same rows in the same order, a piece at a time | one piece of at most `BATCH_BYTES` (8 MiB, decoded) | the record, where one segment can be a closed day of large answers |

A streamed read plans its pieces from the footer. A row group under the
bound is one piece. A larger one is cut along the pages of its widest
column, each of which states the bytes it decodes to. A page that is over
the bound on its own (one row larger than the bound, or a value stored once
and repeated many times) is cut by its mean row, at least one row a piece.
Nothing is refused for its size. Segments written as one large row group,
before the byte bound, are read the same way and within the same bound.

Compaction reads its inputs as streams and writes each piece as it reads it,
so folding a day holds a piece and the row group being written. The rows of
the segment it writes, and their order, are unchanged.

### What a segment states about itself

A writer can state labels in a segment's footer: facts about the segment
that a reader may act on, such as whose rows it holds. The ledger's record
states two on every account segment, `galata.account` (the alias) and
`galata.account_fp` (the keyed fingerprint of its address), and a replay
addresses each payload by them. The capture archive states none.

- **A merge states what its inputs state.** The merged segment carries the
  labels of the segments it replaces, each with its value, whatever they
  are: `galata-segments` compares them whole and does not know what one
  means. Segments that state nothing merge into exactly the segment they
  always did.
- **A set that disagrees is not merged.** Where a partition's segments state
  different labels, one stating none beside one stating some included, the
  set is left as it was: every segment and every row, and no partial file.
  The run names the partition (`Compacted::left`, logged as a warning by
  `galata-compact` and by the ledger) and goes on to the others. It is asked
  again on every run, and merged by the first that finds its segments
  agreeing.
- **A segment can be given its labels again** (`relabel`): rewritten under
  its own name, with its rows, their order and the columns its footer
  states bounds for as they were. It is written to the segment's temporary
  name, synced and renamed over the original, so an interrupted rewrite
  leaves the segment as it was. It is right for a segment a tool rewrote
  without its labels, where another segment of the same partition still
  states them. It is not a way to change whose rows a segment holds.

Until 2026-12-05 a merge wrote its segment with no labels. The ledger's
record had been compacted hourly since 2026-11-28, so by then 515 of its
segments, holding nearly every row, stated no account, and a transfer read
back from one at a start was read as nobody's. A ledger's start now restores
them: see [The account ledger](account-ledger.md#the-account-ledger).

### What a replay holds

`replay::stream_range` merges the segments of a receipt range into receipt
order, then sequence. It opens a segment when the merge reaches the first
receipt in the segment's name, and reads it a piece at a time. What it holds
is one piece of each segment overlapping the moment being replayed. Before
2026-12-05 it held each of those segments whole, so a start's memory
followed the record's largest file.

Almost every segment is already in receipt order. A few are not: a compacted
hour in which a fetched answer was written a second after a streamed frame
it precedes. The order is restored exactly, without reading ahead:

- A row read from a segment is held until no unread row of that segment can
  precede it.
- Within the row group being read, that is known from the group's receipt
  and sequence columns, which are read on their own before its payloads (16
  bytes a row). A row group that is one piece needs no such read.
- For the row groups after it, that is known from the least receipt each
  one's footer states. A row is yielded only when its receipt is strictly
  earlier than all of them; a row sharing a receipt with a later group waits
  for that group.
- A row group whose footer states no least receipt rules nothing out. Every
  row before it is held until it is read, and the segment's path is logged.
  A segment with no statistics at all is therefore held whole, as every
  segment was before.

So a segment in order holds one piece, and a segment out of order holds one
piece and the rows that are out of place. The most payload bytes a replay
has held is counted (`Replay::most_held_bytes`), and logged once where it
passes 128 MiB (`HELD_LOG_BYTES`).

`read_range` and `read_all` collect a replay into a `Vec`, so they hold the
range by design. They are for ranges known to be small.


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
