# Measured

*Every figure this tree acts on, and where it came from. A number with no entry
here is a number nobody has justified.*

The rule: **a figure from someone else's benchmark is a hypothesis, not a
decision.** Carried figures are marked as such, so nothing reads as this tree's
own measurement until this tree has taken it.

---

## Carried from the predecessor — NOT measured here

`../legacy/galata-legacy`, measured against live venues over a 78-minute soak
and a 5-hour archive. Every one of these is acted on today and none has been
re-taken in this tree.

| figure | value | what it decided | where |
|---|---|---|---|
| row-group knee | **16,384 rows** | `MAX_ROW_GROUP_ROWS` | `writer.rs` |
| window decode at the library default | 10.034 MB | that the default was wrong for this workload | `writer.rs` |
| window decode at 16,384 | 0.373 MB | the knee | `writer.rs` |
| file-size cost of 16,384 | +26.5% | accepted deliberately | `writer.rs` |
| fixture the above was taken on | 1,757,937 rows · 24.9 MB · 5 hours | the scale the knee holds at | `writer.rs` |
| archive volume | 551 MB/day, 145,387 segments/day | that compaction ships with the writer | `compact.rs` |
| Hyperliquid public book cadence | 5.27 s | why `bbo` was chosen over `l2Book` | `wire.rs`, at `channel_of` |
| Hyperliquid session lifetime | ~10.4 min observed | `OBSERVED_LIFETIME_SECS` | `adapters/hyperliquid` |
| Hyperliquid candle reach | 5,000 bars per (coin, interval) | the candle `Paging` | `adapters/hyperliquid` |
| Hyperliquid funding page | 500 rows, forward from start | the funding `Paging` | `adapters/hyperliquid` |
| Hyperliquid request budget | 1,200 weight/min per IP | `Budget` | `adapters/hyperliquid` |
| per-ticker volume, Hyperliquid | ~111 MB/day (book 21, trades 45, candles 44) | disk sizing | not yet used |

**The row-group table's known weakness.** It was taken on **one** dataset and
then applied to all of them. A row count is not row-width independent: 16,384
narrow quote rows and 16,384 wide book rows are wholly different amounts of
bytes. See the open question below.

## Read elsewhere, acted on by nobody

Recorded so a later measurement has something to disagree with.

| claim | source | status |
|---|---|---|
| `sonic-rs` is 3–4× `serde_json`, 1.5–2× `simd-json` at deserialisation | its own benchmarks | **not adopted.** No capture path exists to measure against, and the normaliser already avoids a `Value` tree |
| `LZ4_RAW` decompresses markedly faster than ZSTD at a worse ratio | `arrow-rs` docs | **knob added, default unchanged.** `Codec` is declarable; both callers still say Zstd |
| ~1M rows per group is right for time-sorted range reads | general parquet guidance | **contradicted for this workload**, with reasoning, at `MAX_ROW_GROUP_ROWS` |
| a hot loop can spend a large share of its time in the panic-catching machinery (`__rust_try`, `__rust_maybe_catch_panic`, the panic-count thread-local) | a published profile of another program | **guard kept.** See the open question below |

## Measured in this tree

| figure | value | how |
|---|---|---|
| row groups selected by a 100 µs window over a 50,000-row segment | **1 of 4** | `a_narrow_range_decodes_few_groups`, `tests/durability.rs` |
| `bbo`'s frame shape | **`data.bbo` is a flat `[bid, ask]`**, not `l2Book`'s `levels: [[bids],[asks]]` | first live run, 2026-09-20 |
| an **unlisted** coin on the WS endpoint | **the venue closes the connection**, taking every other subscription with it | probed 2026-09-20 |
| `xyz:` HIP-3 subscriptions | **work on every channel** — trades, bbo, candle, activeAssetCtx | probed 2026-09-20 |
| `activeAssetCtx` on the HIP-3 dex | **yes** — carries funding and open interest for `xyz:` coins | probed 2026-09-20 |
| WTI crude's name on the `xyz` dex | **`CL`**, not `WTIOIL` | `meta` with `dex = "xyz"`, 123 assets |
| session resets over 18 s, six instruments incl. three HIP-3 | **17** | `/tmp/dw2.log` |
| session resets over 16 s, three main-dex instruments | **0**, 12/12 pairs live | `/tmp/dw3.log` |
| session resets over 25 s, **all six** instruments with `CL` for WTI | **0**, 24/24 subscriptions held, 24/24 pairs live | 2026-09-20 |

### The two things the first live run overturned

**`bbo` does not send `levels`.** Third-party sources describe it as
"functionally equivalent to `l2Book` with `nLevels: 1, strict: true`", which is
true of its *meaning* and false of its *shape*. Every frame failed to
normalise, and the record held all of them — which is what made the real shape
readable afterwards rather than guessable. This is the entry above in *answered
by reading, not by running* being overturned by running, which is why that
section exists.

**An UNLISTED coin kills the whole connection — and HIP-3 has nothing to do
with it.**

The first reading of this was wrong and is corrected here, because a
measurement recorded with the wrong cause is worse than none. The observation
was right — seventeen resets in eighteen seconds, every instrument dead — and
the conclusion drawn from it, *a HIP-3 subscription kills the connection*, was
not. Probing each form separately:

```text
  {"type":"bbo","coin":"BTC"}                       streams
  {"type":"bbo","coin":"xyz:XYZ100"}                streams
  {"type":"bbo","coin":"xyz:SP500"}                 streams
  {"type":"bbo","coin":"xyz:GOLD"}                  subscribes, quiet (closed)
  {"type":"bbo","coin":"xyz:WTIOIL"}                CONNECTION RESET
  {"type":"bbo","coin":"XYZ100","dex":"xyz"}        CONNECTION RESET
```

Every `xyz:` channel works — trades, bbo, candle and activeAssetCtx alike. The
one that fails is the one naming a coin the venue does not list, and `meta`
with `dex = "xyz"` shows why: the universe holds `xyz:CL` and `xyz:BRENTOIL`,
and no `WTIOIL`. Two published sources disagreed about WTI crude's name; the
venue's own universe settled it.

What remains true, and matters more than the name:

1. **An unknown coin is answered by a hang-up, not a refusal**, and it takes
   every other subscription on that socket with it. One wrong ticker in a
   configuration file stops all capture — and it looks like a network problem.
2. **The loop lets that happen.** `Subscribed::Refused` exists and nothing
   populates it, because this venue does not answer. A subscription that
   consistently precedes a close should be quarantined and reported refused
   rather than retried forever at the cost of everything else.
3. **A configuration should be checked against the venue's universe at boot.**
   `meta` answers it in one request. That needs the REST client, which is the
   next change — and this is now the strongest reason for it.

## The first soak — 38 minutes, six instruments, four series

Release build, Hyperliquid mainnet, 2026-09-20. BTC, ETH, HYPE on the main perp
dex; CL, XYZ100, GOLD on the `xyz` HIP-3 dex. Subscribed: trades, quotes
(`bbo`), candles (1m) and funding (`activeAssetCtx`).

| figure | value |
|---|---|
| elapsed | 38 min, to a clean stop |
| archive | **18 MB**, **4,510 segments** |
| rate | ~28 MB/hour → **~670 MB/day**, **~112 MB/day/instrument** |
| *(at 11 min)* | 5.1 MB, 1,280 segments — the rate held over the whole run |
| subscriptions held | 24 of 24, throughout |
| session failures | **0** |
| **rotations** | **at least three** — one per 8 min of the 38 |
| **gap segments written** | **0** |
| clean-shutdown marker | written on SIGINT, so the next start reports downtime rather than a crash |

### Rotate-ahead is free, and this is the measurement

A handover happened and **no gap was published, because none occurred.** The
predecessor measured the alternative: a naive reconnect left a p50 handover of
1.00 s, a maximum of 66.00 s and 0.371% of the day uncovered. Here the same
event cost nothing observable — no gap row, no failed session, no interruption
in any pair's coverage.

### `bbo` is not the volume problem it might have been

The open question was whether an event-driven top-of-book would cost far more
than the 5.27 s throttled snapshot it replaces. It does not:

```text
  kind=candles   1.2 MB   310 files
  kind=funding   1.2 MB   312 files
  kind=quotes    1.2 MB   312 files     <- bbo
  kind=trades    1.3 MB   312 files
  kind=pong      124 KB    31 files     <- 2.4%, keepalive echoes
```

All four are level. Being emitted only when the top of book changes **on a
block** bounds it, exactly as the venue's documentation implied — and unlike
the frame *shape*, that part was right.

The per-instrument rate, ~112 MB/day, is within a percent of the predecessor's
~111 MB/day/ticker on the same venue with a different series mix. Two
independent measurements agreeing is worth more than either alone.

### And one thing nobody asked

**Keepalive echoes are archived**, under `kind=pong`, at 2.4% of volume. That
is the record's rule working as written — a frame carrying no observation still
arrived, and the record records arrivals — and it is a real cost. It buys
something: a pong is evidence the connection was alive at that moment, which is
a claim about coverage rather than about the market. Left as is, recorded so
the cost is a decision rather than an accident.

## The walk — 12 requests, one cold start, 2026-09-20

A cold start into an empty record, release build, mainnet, all six instruments.
Read back off disk with `cargo run --example walked`, which counts *fetched*
payloads and the span of venue time each covers — because a walk's report says
what was **asked for**, and only the record says what arrived.

```
walk of candles at 1m: asked 7d, the venue holds 3d 11h 20m,
                       covered 3d 11h 20m in 6 requests
walk of funding, paged forward: asked 7d, no stated bound,
                       covered 7d in 6 requests
```

| series  | per instrument | rows  | span   | pages | elapsed |
|---------|----------------|-------|--------|-------|---------|
| candles | 1 request      | 5,001 | 3.47 d | 1     | ~1.4 s  |
| funding | 1 request      | 168   | 6.96 d | 1     | ~1.9 s  |

Identical for `BTC`, `ETH`, `HYPE` and for `xyz:CL`, `xyz:GOLD`, `xyz:XYZ100`
— **the HIP-3 dex serves history exactly as the main one does**, which was not
known before this run.

### The reach is one page, so the backward cap cannot bind

5,001 rows against a declared `max_rows_per_call` of 5,000 and a `max_rows` of
5,000. The two being equal is the whole shape of the backward walk here: the
venue's reach **is** one page, so a candle walk is one request per instrument
and `walk_cap` can never truncate it. The cap still exists and is still tested,
because the forward walk can hit it and because the next venue may not have
this property.

The off-by-one is the venue's, not ours: it returns the bar *containing* each
endpoint, so an inclusive range of 5,000 minutes holds 5,001 bars. Nothing
downstream cares — identity is content-derived and a duplicate bar is the same
bar.

### Funding stopped because the page was short, not because it was told to

168 hourly rows for 7 days, against a page size of 500. One page, a short one,
and the walk stopped — the condition that ends a forward walk is the page,
never a count the caller kept. A 7-day cold start will never page twice here;
the paging loop is exercised by the tests rather than by this run, which is
worth saying plainly rather than claiming the run covered it.

### What the record's clock cost

The record is dated by **receipt**, so all twelve of these pages sit under
`date=2026-09-20` whatever they cover. That is correct — the record records
arrivals — and it is exactly why `WalkInterval` distinguishes a width the
stream pushes from one it does not. At 1m the receipt clock tracks the truth
because live capture keeps it there. At 1h it would not, and an hourly walk
resuming from it would ask for one minute and report success.

## The `xyz` instruments have no calendar — measured 2026-09-20

**The roadmap was wrong, and the record settled it.** Tier 2 asserted that
WTIOIL, XYZ100 and GOLD run Sun 18:00 ET to Fri 17:00 ET. They do not. Three and
a half days of minute bars, walked from the venue and read back off disk, count
bars **carrying a trade** by hour of the week in `America/New_York`:

```
xyz:XYZ100        0   1   2   3   4   5  ...  16  17  18  19  20  21  22  23
Thu               .   .   .   .   .   .       60  60  60  60  60  60  60  60
Fri              60  60  60  60  60  60       60  59  56  51  57  56  60  54
Sat              51  52  57  55  57  60       60  60  60  60  60  60  60  60
Sun              60  60  60  60  60  60       60  54   .   .   .   .   .   .
```

Friday 17:00 ET — the claimed close — is 59 traded minutes of 60. Saturday, the
claimed dead day, never falls below 46. `xyz:CL` is 60/60 across the entire
weekend. BTC, a genuinely continuous crypto perp, reads the same, which is the
control that says the tool can read a continuous market.

### Quiet is not closed, and gold is why the distinction is in the tool

`xyz:GOLD` thins on Saturday morning — 29 traded minutes in the 06:00 hour, 31
at 04:00 — and never reaches zero for a single hour. A measure counting
**volume** would have called that a close. Counting **trades** shows it for what
it is: an open market with thin liquidity, ragged rather than contiguous. A real
close is a solid block of `0/60`, and nothing here shows one.

### Which direction the error would have run

This is the part that matters more than the constant. Everything about gap
clipping rests on an unknown schedule **overstating** a loss. A believed-but-false
calendar inverts it:

```
  believed closed, actually open  ──▶  a real Saturday outage is clipped to
                                       nothing. clipped = "sessions", a
                                       zero-length gap, and the row claims to
                                       be TIGHT.
```

The hole nobody looks for, written confidently by the component whose whole
purpose is to prevent it. So: **a calendar is measured before it is declared**,
and `cargo run --example when-open` is the measurement.

### What a calendar will need, when one is real

Not built — no instrument here has hours, so the machinery would have no caller.
Recorded so the next set does not start from an assumption:

- An **IANA zone**, never a three-letter abbreviation. `CST` is US Central,
  China and Cuba, and an abbreviation cannot express DST at all.
- A library that **exposes DST ambiguity**. `chrono` answers a civil time inside
  a spring-forward gap with `MappedLocalTime::None` and nothing further; `jiff`
  gives the RFC 5545 compatible strategy plus `tz::AmbiguousZoned`. A venue
  opening at 02:30 has a boundary that does not exist on one Sunday a year.
- A **bundled** tz database, against jiff's own default. A minimal container has
  no `/usr/share/zoneinfo`, and two processes resolving against different
  databases disagree about whether a market was open — silently, and only near a
  transition. The cost is that a rule change arrives on a release rather than a
  system update; pinned in `Cargo.lock`, that is auditable.

`jiff` is a **dev-dependency**: the library itself needs no tz conversion, and
putting a tz database in every consumer's binary for a feature nothing uses is
not a trade worth making yet.

## `venue` cannot be both a column and a partition level — DuckDB 1.5.5, 2026-09-21

The roadmap said to fix legacy's tape by making `venue` *"a column, not only a
partition level"*. The diagnosis was right and the remedy was not, and one tree
settled it. Two files, each under a `venue=` directory, one of whose **column
deliberately disagrees with its path**:

| read | reported venue |
|---|---|
| `hive_partitioning=true` | the **path** |
| no argument at all (the default) | the **path** |
| `hive_partitioning=false` | the **column** |

So a value written both ways answers the same query two ways depending on a
flag, and nothing warns. The published discussion of this points at a
*duplicate column* error; that is a case-sensitivity bug (`FOO` against `foo`),
and the exact-match case does not error — it silently picks one.

**So the tape writes it once, in the data.** `tape/kind=<kind>/date=<date>/`,
with `venue` and `ticker` as columns sorted `(venue, ticker, at_micros)`.
Verified against a written tape, with **no flags at all**:

```sql
SELECT venue, ticker, bid_px FROM read_parquet('tape/kind=quotes/**/*.parquet')
```
```
hyperliquid  BTC      81213.000000000000000000
hyperliquid  ETH       3100.500000000000000000
rh-chain     BTC      81240.000000000000000000
rh-crypto    BTC      81250.000000000000000000
```

Cross-venue BTC is one predicate on one table, which is what the quotes dataset
was for. Pruning moves from directories to row-group statistics on a sorted
column — the same mechanism that already keeps ticker out of the path, applied
one level up.

### The cost, paid knowingly

`rm -rf` no longer deletes one venue's tape. The tape is a cache, a rebuild
filters on the column, and **the archive** — where retention actually
happens — keeps `venue=` above `kind=` precisely so a venue's bytes are one
subtree. The two stores order their levels differently because their units
differ, which was already true before this.

### And a guarantee that was claimed and is not available

`schema_for` was written as an exhaustive match, documented as *"a dataset added
to `Kind` is a compile error here"*. It is not: `Kind` is `#[non_exhaustive]`
and the tape is a different crate, so the compiler **requires** a catch-all and
can never complain about a missing arm. The claim was false as written.

It now returns `Option`, the catch-all refuses by name, and a test over
`Kind::ALL` catches a dataset that was added and never projected. The check
moves from build time to test time, which is what `#[non_exhaustive]` costs its
consumers — worth stating rather than claiming a guarantee that is not there.

## The rebuild, against a real archive — 2026-09-21

An hour and three quarters of live capture, rebuilt from the archive through
the one path.

```
253,044 payloads → 361,928 rows in 15 segments (0 unparsed)
      50 MB archive  →  6.9 MB tape
```

**Seven times smaller**, which is what the projection is for: the archive holds
whole JSON frames verbatim, the tape holds typed columns of what they meant.

| dataset | rows |
|---|---|
| quotes | 159,062 |
| trades | 70,477 |
| candles | 54,643 |
| funding | 39,377 |
| marks | 38,369 |

More rows than payloads, because a walked candle page is one payload and 5,001
bars — the one place in this system where the ratio is not near one.

### Determinism, proved on the real archive

Two runs over a **frozen copy** wrote the same 15 segment names and
byte-identical files. Two runs over the *live* archive did not, and correctly
so: the soak added ~1,900 payloads between them, and the segment names said so
(`s-0_252926` against `s-0_254858`). A name that carries the sequence range is
what makes the difference visible rather than silent.

### Rows are dated by the venue's clock, and here is the proof

Every archive segment in this run is named `date=2026-09-20`, because the
archive dates by **receipt**. The tape it rebuilt into:

```
  kind=candles/date=2026-09-17 … 2026-09-20      4 days
  kind=funding/date=2026-09-13 … 2026-09-20      8 days
  kind=quotes /date=2026-09-20                   1 day
```

The walked history landed under the dates it is *about*. Had the tape dated by
receipt like the archive, a date predicate over last week's funding would have
found nothing — the rows would all be filed under the day they were fetched.

### The two-clock latency, which is the figure only two clocks can produce

```sql
SELECT venue, ticker, avg(recv_micros - at_micros)/1000 AS lag_ms ...
```

| ticker | quotes | avg spread | lag ms |
|---|---|---|---|
| BTC | 38,568 | 1.1342 | 320.6 |
| ETH | 40,095 | 0.1093 | 321.8 |
| HYPE | 32,875 | 0.0034 | 321.6 |
| CL | 20,437 | 0.0043 | 318.3 |
| GOLD | 8,881 | 0.1118 | 319.8 |
| XYZ100 | 18,206 | 1.1486 | 318.9 |

**~320 ms, and flat across all six instruments** — including the three on the
HIP-3 dex. A figure that does not vary by instrument is not about the
instrument: it is the venue's own publishing cadence plus the path to us, which
is exactly what a single timestamp column could never have told apart from a
slow instrument.

### One cost worth naming

Deciding there was *nothing* to rebuild for an empty date took **25 seconds**,
because listing the partitions of a 12,000-segment archive walks the tree before
any name is compared. The two prunings work on the segments; nothing yet prunes
the *directory walk* by date, and a `date=` partition is right there in the
path. Not fixed here, and the figure is recorded so the fix has a baseline.

## The date pruning, and the bound — 2026-09-21

### 25 s → 12 ms

Deciding there was nothing to rebuild for an empty date was **25 seconds** over
a 17,000-segment archive, because the partition walk read every file name before
comparing anything. Pruning `date=` directories that cannot overlap the range,
before opening them:

```
  empty date, 17,000 segments    25 s  →  0.012 s
```

Two thousand times, and the change is a conditional on a directory name. The
knowledge lives in the store that writes the layout rather than in
`galata-segments`, because a segment store that knew one caller's partitioning
scheme would be wrong for the next.

### The bound is the minimum, and here is it costing something

Opened over the five datasets of a real rebuild:

```
  scopes: kind=quotes, kind=candles, kind=funding, kind=marks, kind=trades
  bound:  stream_seq <= 285041          the rebuild wrote 285051 payloads
```

**Ten short of the greatest.** One dataset's last commit lagged the others by
ten sequences, and the bound took the lesser. A view taken at the maximum would
have claimed coverage that one dataset does not have — complete for four,
silently holed for the fifth, with an absent row and a not-yet-written row
looking identical.

That is the whole argument for the minimum, and it is not hypothetical: it cost
ten rows on the first real tape this was pointed at.

### A unit mismatch the design did not survive

This was written intending *"a window past the bound is refused, not
truncated"*. It does not survive contact with the units.

A tape segment is named by the **sequence** range it covers, so a sequence is
what the store can state about itself. A window is in **venue time**. The tape
holds no mapping between them, so the window *selects* and the bound
*restricts*, both per row — and refusing a window past the bound is not offered,
because deriving the time it would need (the greatest `at_micros` below the
bound, say) would state a completeness the tape cannot know.

A smaller thing fell out of it, worth writing down because it will surprise
somebody: **a row with no venue time is filed by our clock**, because a row must
land in some partition. The time filter keeps it — it is not *at* any time — but
the `date=` pruning reaches it only where the window also covers the day it was
received. The alternative is scanning every partition on every read in case one
holds a timeless row, which is the pruning thrown away for a case that is rare
by construction.

## Compaction, against a real archive — 2026-09-21

Three hours of one venue, six instruments, four series: **92 MB in 22,009
segments**. Compacting every *closed* partition — today's are still being
written to and are left alone:

```
  14,719 segments  →  6        in 3.8 seconds
  whole tree        22,009 → 7,296 segments
                    94 MB   →  43 MB
```

**A 54% reduction from merging alone**, before any retention. The saving is not
the data — the rows are identical — it is per-file parquet overhead: a footer, a
schema and a set of column chunk headers, 22,000 times, against a mean segment
of a few kilobytes.

This is also the answer to a question the flush cadence raises. `flush_secs = 2`
is chosen so a crash converts at most two seconds into a gap, and it costs
~7,000 files an hour per venue. Compaction is what makes that trade affordable:
the durability window stays at two seconds, and the file count is paid down
afterwards, on closed partitions, where nothing is racing.

*Revisited 2026-12-09:* paid down afterwards was not free once each service
ran in a VM of its own. Every file capture wrote stayed held by the host
after flows' compaction removed it, until the host's vnodes ran out (see
"Files the host holds for capture"). The two seconds are kept; the files are
now made in a staging volume of capture's own and promoted merged.

### Retention expires nothing, and that is the shipped behaviour

Run against the real tree with no `[retention]` block:

```
  exit 3 — no retention is declared, so nothing expires
```

With a policy declared and a partition genuinely expired, the **default still
removes nothing**:

```
  1 partitions, 0.0 MB, 1 unclassified — nothing was removed. Pass --delete
```

And the unclassified subtree — a directory put there by hand that no family
claims — survived `--delete` untouched, which is the behaviour that matters:
the tool removed exactly what a declared horizon selected and nothing else.

There is no `--dry-run`. Forgetting a flag that protects is a deletion;
forgetting one that destroys is a report.

## The soak, at three hours

```
  3h 00m · 90 MB · 21,439 segments · 0 gaps · 0 session failures
```

~30 MB/hour → **~720 MB/day**, ~120 MB/day/instrument, which holds the
11-minute and 38-minute figures out to three hours and agrees with the
predecessor's ~111 to within a tenth. Rotation continued to be free: roughly
twenty handovers, none of which published a gap.

## The nine-hour soak, and the defect it found — 2026-09-21

```
  8h 52m · 259 MB · 0 session-failure-free hours but ONE reset · 0 parse failures
```

One connection reset in nearly nine hours, at 03:07:41 — `Connection reset by
peer`. The system did what it was built to do: published **24 gaps**, one per
declared pair (6 instruments × 4 series), each recorded durably *before* it was
emitted, and carried on. About twenty rotations, none of which published
anything, because none of them lost coverage.

### And then the rebuild had no gaps in it

All 24 came back as `unparsed`:

```
  venue        ticker   channel   error
  hyperliquid  BTC      gaps      unrecognised channel "gaps"
```

The bytes survived; **the meaning did not**. Two causes, both ours:

1. `record_generated` stored the event as `format!("{:?}", …)` — a *readable
   rendering*, chosen deliberately in an earlier change, and not
   round-trippable.
2. The one path handed every replayed payload to the **venue adapter**, and a
   gap is not a venue frame. The adapter was right to refuse it.

A gap that cannot be rebuilt is an absence again, which is precisely what
recording it durably was supposed to prevent. The evidence of an outage survived
the outage and did not survive the rebuild.

### Fixed, and proved on a real crash rather than a fixture

A capture was killed with `SIGKILL` mid-buffer, restarted, and the restart
reported the window it had not been covering. Rebuilt:

```
  1,047 payloads → 32,790 rows in 17 segments (0 unparsed)
```

| ticker | series | cause | clipped | seconds |
|---|---|---|---|---|
| BTC | quotes | crash_unflushed | continuous | 7.5 |
| CL | trades | crash_unflushed | continuous | 7.5 |

24 rows, 6 instruments, 4 series — dated from the **last durable receipt**, not
from when the loss was noticed, which is what keeps the interval from
understating itself by exactly the buffer that was outstanding.

### A restart of a watchlist-only venue left no gap (2026-12-01)

Every service was restarted at 20:14 UTC. Hyperliquid's capture, whose
instruments are pinned, published its restart gaps at the start
(`published the window this process was not covering gaps=9`). `derive-xyz`
pins nothing and follows the watchlist; at the start its set was empty, so it
published none. Its four pairs were silent from 20:14:04 to 20:14:24.4 — the
stop, the start at 20:14:06, and the watchlist's subscription at 20:14:22:

| pair | quotes 19:30–20:40 | silence |
|---|---|---|
| ETH-PERP | 3,153 | 20 s, to 20:14:24.361 |
| ETH-20270129-1600-P | 3,152 | 20 s, to 20:14:24.424 |
| ETH-20270129-1900-C | 3,150 | 20 s, to 20:14:24.527 |
| ETH (index) | 1,063 | 21 s, to 20:14:25.613 |

The archive's `kind=gaps` held nothing for it, and the record's judge found
nothing at 21:05: it checks structure and age, not each pair's continuity.
Quotes cannot be fetched afterwards, so the hole is the record's for good. Fixed
by `record-restart-gaps-for-watched-pairs`: the restart window is kept, and the
watchlist's first read gaps each watched pair the record held in the day before.

### What `Origin` was doing wrong

```rust
enum Origin { Streamed, Fetched, Replay }
```

The first two say **how the bytes came to exist**. The third says **which route
this payload is taking now**. One slot answering two questions is why a payload
the system generated had nowhere to say so.

The route is a type now — `Replayed`, which only `replay` constructs and which
cannot be opened by a caller — and it is *stronger* than what it replaced: the
old guard asked somebody to set a field correctly, and this one does not
compile if you get it wrong. **It caught the rebuild on the first build**, which
had been passing replayed payloads to the archiving entry point and relying on
the field to save it.

### And a precision trap avoided on the way past

`rust_decimal`'s ordinary serde emits a float-looking value and deserialises it
**through `f64`** — precision loss, in the type chosen precisely because `f64`
loses precision. The `serde-str` feature makes every `Decimal` round-trip as a
string, globally; per-field annotations were the alternative and were rejected
because thirty fields is thirty chances to forget one, silently.

Asserted: `0.000000000000000123` is stored as that string and read back equal.

## The broker, against a real server — 2026-09-21

`galata-broker` is the fourth crate. The wall it exists for, measured rather
than asserted:

```
  cargo tree -p galata-broker  →  0 parquet crates, 0 arrow crates
```

A component that reads the stream takes the vocabulary and the broker and gets
no store with them. In the predecessor tree eighteen crates reached the bus
through the crate that also owned the archive writer, so the one crate whose
entire justification was linking no history linked `parquet` transitively.
`check-workspace-deps.sh` now holds this, and the plant proves it fails.

### The boot asymmetry, three cases against `nats-server`

| case | behaviour | exit |
|---|---|---|
| broker absent (dead port) | warns, runs on `NullSink`, capture unaffected | — |
| wrong password | refuses to boot, naming identity and variable | **1** |
| correct | publishes | — |

```
Error: Rejected { addr: "nats://127.0.0.1:4222", identity: "datawatch",
                  var: "GALATA_PW", reason: "authorization violation" }
```

The password does not appear, because `BrokerIdentity` has no derived `Debug`.

Both cases arrived as one error in the predecessor, which is why *archiving
everything and publishing nothing for a day* looked exactly like *a broker
outage for a day*.

### A second process, linking no parquet

```
listening on markets.hyperliquid.BTC.quotes
seq=1332  hyperliquid BTC  at=Some(1789976093843000) quotes
seq=1334  hyperliquid BTC  at=Some(1789976093909000) quotes
```

and a wildcard across instruments:

```
listening on markets.hyperliquid.*.trades
seq=1692  hyperliquid ETH  ...
seq=1706  hyperliquid BTC  ...
```

The `seq` is the archive row the bytes are in — the road back from any message
to what actually arrived.

### The one place this design departs from the predecessor

`Sink::emit` is **synchronous**, so `NatsSink` hands over through a bounded
channel with `try_send`. A full channel drops and counts; it never blocks the
thread that is archiving. The predecessor awaits its publish inside the one
path, so a slow broker slows capture there.

The drop count was, briefly, a number only a unit test could see. It is on the
status surface as `sink_dropped`, because **a drop that is counted and never
published is a drop nobody sees** — which is exactly the failure the counter
exists to prevent.

## The vault blocker was a conflation — 2026-09-21

Tier 5 read *"blocked on galata-vault 0.1.0 reaching crates.io"*. It is still
unpublished; `cargo search galata-vault` returns nothing. What that blocks was
never checked, and checking it took one reading of the loader.

`Config::load_from_str` takes **the text and its provenance**, not a path, and
`Origin::Document { name, version }` has existed since Tier 0 with the comment
*"named so the shape of every refusal is settled before the second source
exists"*. So a vault-backed loader is:

```rust
let (text, version) = vault.get("datawatch").await?;
Config::load_from_str(&text, Origin::Document { name, version }, &Resolver)
```

and lives wherever the vault client already is. **This crate takes no vault
dependency to be vault-backed**, so it publishes without one. The blocker
applies to a vault-*backed binary*; those two were conflated.

Verified: `--no-default-features --features hyperliquid` builds and links
**zero NATS crates** — no vault, no broker.

### Three places the tooling was right and I was not

1. **A test that defeated itself.** An in-file test asserting *"no vault token
   is named in this crate"* named `GV_TOKEN` in its own assertion list, so the
   file contained it and the test failed against itself. That check belongs in
   a guard that reads each file only as far as its first `#[cfg(test)]`.

2. **A plant that proved nothing.** The new guard's plant *appended* its
   violation — landing after `#[cfg(test)]`, in the region the check
   deliberately ignores. The planted run **passed**. This is the exact failure
   `check-ingest-callers.sh` documents in its own header, and it was walked
   into anyway. The plant now inserts before the tests.

3. **A second plant the harness caught.** Appending `galata-segments` to the
   broker's manifest landed it in `[dev-dependencies]` — which correctly does
   **not** break the wall, because a dev dependency is not propagated to a
   consumer. The rule was right to check only `[dependencies]`; the plant was
   wrong, and `test-guards.sh` said so rather than letting a guard be trusted
   on the strength of a plant that never tested it.

### And a constraint that produced a better design

This workspace forbids `unsafe`, and `std::env::set_var` is `unsafe` in edition
2024 — so a rule that reads the environment for itself is a rule **no test can
exercise**. The two-source reconciliation therefore became a pure function
taking two `Option<String>`, with the environment read as one line above it.

The part with the judgement in it is now the part that is tested, which is the
right way round and would not have been arrived at without the constraint.

## Capture, configured from a vault — against a real server, 2026-09-21

`gv-server local` on loopback, a project, an `acme/prod` environment and the
shipped configuration stored as document `datawatch` v1. Run rather than
reasoned about, because the three refusals were written from an SDK's error
kinds and two of them turned out to describe something else.

**It works end to end.** `galata-datawatch-vault hyperliquid`, with a `config`
token and no file anywhere, fetched the document, validated it through
`Config::load`, booted capture and walked candles off the live venue:

```
  INFO boot: no broker is configured; events are recorded and not published
  INFO capture::run: walk of candles at 1m: asked 7d, the venue holds 3d 11h 20m,
       covered 3d 11h 20m in 1 requests venue="hyperliquid"
```

### What the document costs at boot

Time from exec to the venue refusal — naming a venue the configuration does not
declare, so the process stops immediately after `Config::load` and the figure is
the load and nothing after it. Ten runs each.

```
  from a document (loopback vault)   median 37.0 ms   min 35.0   max 50.0
  from a file on disk                median 28.7 ms   min 26.6   max 32.3
  ──────────────────────────────────────────────────────────────────────
  the document costs                          8.3 ms
```

8.3 ms, once, at boot, for a process that then runs for days. Nothing was
published to compare against — the search for a loopback-versus-file figure
returned none — so this is taken rather than carried. The file binary's FIRST
run took **44 seconds**, which is not a config cost: it is the macOS first-exec
signature validation and cold page-in that galata-vault's own conformance script
was mis-diagnosing as a dead server. Dropped from the median, and recorded
because it would otherwise look like the file path was catastrophic.

### Two refusals described something that does not happen

- **`read` reads configuration documents.** The refusal said *a token whose
  scope includes `config`*. It is wrong: a `read` token serves the document
  perfectly well, and only `meta` is refused — *"this credential cannot read
  configs"*. The message named a scope because the scope seemed obvious from
  the name, and naming it restated a rule belonging to the vault. This is the
  same mistake `check-secret-reach.sh` refuses for `GV_TOKEN`, arriving a second
  time by a route the guard cannot see: **a copy of somebody else's rule
  disagrees rather than fails.** The scope is gone from the message; the vault's
  own sentence is the authority.

- **The ordinary unreachable case never reaches our `Unreachable`.**
  `Vault::from_env` opens the vault, so a stopped server is refused by the SDK
  before `VaultConfig::fetch` is called — in **0.04 s**, not at the 120 s
  timeout. Our variant now covers only a vault that disappears between opening
  and reading, and says so.

  The SDK's message carries the URL: `could not reach http://127.0.0.1:8751`.
  `check-endpoint-reach.sh` governs this tree's own messages and cannot reach a
  dependency's, which is worth knowing rather than worth fixing here.

### The refusals that do hold

```
  a meta token          the vault refused to serve datawatch: ... cannot read configs
  both variables set    GALATA_CONFIG names ... and GALATA_CONFIG_DOCUMENT names ...
                        unset one
  no document named     GALATA_CONFIG_DOCUMENT is not set, and it names the
                        document to capture from
```

The middle one is the same sentence the file binary gives, from the same
function, which is what moving `document_from_env` beside `FileSource::from_env`
bought.

---

## The fourth wall, and a carried figure that does not survive it — 2026-09-21

The vault's cost, taken here rather than believed from the predecessor.
`legacy/galata-legacy/planning/draw-from-the-vault.md` priced this on
2026-09-11 as *"a client tree of about 225 crates, much of it `age`'s
localisation stack, which no `age` feature set drops."*

Both halves of that were checked. One holds and one does not.

```
  galata-vault, locked on its own                       221 crates
  legacy's carried figure                              ~225   agrees

  galata-datawatch with `bin`                           310 crates
  the same, plus galata-vault                           414 crates
  ────────────────────────────────────────────────────────────────
  what the vault actually costs this tree               104 crates
```

**The carried figure is right and the decision it would have supported is
wrong.** 221 is the vault's tree measured alone; this tree already links serde,
tokio, reqwest and rustls, so more than half of it is already paid for. Pricing
the change at 225 would have over-stated it by more than twice — and 225 against
a 310-crate binary is the kind of number that stops a design, which is what it
did for eleven days.

The localisation half holds exactly as recorded. It is really there, and no
feature set drops it:

```
  age · age-core · fluent · fluent-bundle · fluent-langneg · fluent-syntax
  i18n-embed · i18n-embed-fl · i18n-embed-impl · intl-memoizer
  rust-embed · rust-embed-impl · rust-embed-utils · unic-langid · unic-langid-impl
```

Which is the argument for the wall rather than against the vault: a tape reader
must not compile a localisation framework to read parquet, and
`check-vault-reach.sh` names every one of these so the wall holds even if the
vault is ever vendored under another name. Planted, the guard goes red naming
13 of them.

**The blocker that was not one.** Legacy also measured that *"Cargo resolves an
optional dependency even with its feature off"*, so an unreachable git URL fails
the build regardless, and concluded that galata-vault needed a public remote
before galata could depend on it in any form. True when taken, and void now:
galata-vault became a registry dependency at 0.1.0 and is now resolved at
0.4.0. The finding did not expire because it was wrong; it expired because
somebody published the crate.

### The 0.1 graph before the 0.4 migration — 2026-09-23

The earlier `221 / 310 -> 414 / 104` figures do not reproduce as written under
the workspace's pinned Cargo 1.98.1. The upgrade therefore measures package
sets again rather than editing one number into another:

```
  rustc                                           1.98.1
  cargo                                           1.98.1

  cargo tree --workspace --prefix none
    unique output packages                            496

  cargo tree -p galata-datawatch --features bin --prefix none
    unique output packages                            335

  cargo tree -p galata-vault --prefix none
    unique output packages                            276

  cargo tree -p galata-datawatch-vault --prefix none
    unique output packages                            484
    packages not in the `bin` Datawatch tree          157
```

These counts are package-output lines from `cargo tree`, deduplicated with
`sort -u`; the marginal figure is the set difference between the vault-backed
member and the `bin` Datawatch tree. The post-upgrade section below repeats the
same commands so the two graphs are comparable.

### The 0.4 graph after the registry migration — 2026-09-23

The workspace now resolves `galata-vault 0.4.0` from crates.io. The lockfile
contains one Vault package and none of the former `client`, `keys`, `proto` or
`seal` packages:

```
                                      0.1 graph     0.4 graph     change
  workspace union                         496           489          -7
  galata-datawatch --features bin         335           335           0
  galata-vault alone                      276           268          -8
  galata-datawatch-vault                  484           478          -6
  marginal over datawatch `bin`           157           151          -6
```

The consolidation does not make the vault boundary disappear. It removes six
packages from Datawatch's marginal vault graph, while the wall still contains
151 packages outside the published `bin` tree. Those figures count output lines
under Cargo 1.98.1; they do not retroactively make the older `221 / 104 /
310 -> 414` table reproducible, and the table above is the comparison this
change owns.

### Published 0.4.0 canary — 2026-09-23

The canary used the GitHub `v0.4.0` macOS ARM64 release archives, not a local
Vault build. Their published SHA-256 values verified before extraction:

```
  gv-aarch64-apple-darwin.tar.xz
    26ba96d1bbbda7ef8b8bfa286f584b6ea9d25f4c515cc6f8f5faa4b6839245dd
  gv-server-aarch64-apple-darwin.tar.xz
    d3e893f8d4ba79945ab058af0b705d2983db585655c92aba268c003eea012b75
```

`gv --version` reported `0.4.0`; Datawatch's lockfile resolved the crates.io
`galata-vault 0.4.0` package. The published server first refused a `0755` data
directory and started only after mode `0700`, as required. A fresh project,
`prod` environment, recovery kit, config document and two secrets were created
in an isolated home. A real Hyperliquid walk and a local NATS connection were
used for startup.

```text
  credential / condition                         observed result
  config scope, no broker                        capture started; venue walk ran
  read --only GALATA_DATAWATCH_PASSWORD          NATS connected; archive created
  config scope, broker-backed                    GALATA_DATAWATCH_PASSWORD named;
                                                 cannot decrypt secrets
  no token                                       neither token source was set
  revoked token                                  unknown, revoked, or expired vault
  one-second token after three seconds            token has expired
  both token sources                             set exactly one
  token file mode 0644                            must be 0600 or 0400
```

After the broker-backed process was running, the Vault server was stopped. The
process remained alive for the following twelve seconds and its `var` tree grew
from 6 to 30 files. A fresh process with the Vault still down refused to start;
it did not read a file or cached document.

Ten broker-backed starts were then measured from process spawn to the first
`publishing` log, including Vault config fetch, broker-secret fetch and NATS
connection. The first followed a Vault server restart; the remaining nine were
warm:

```
  first after server restart                 708.825 ms
  warm median                               719.599 ms
  warm mean                                 770.977 ms
  warm range                                485.960 .. 1520.509 ms
```

These are canary observations, not startup constants. The rollback boundary is
the one in the design: a Datawatch binary may return to `0.1` only before it
has used `0.4`-created vault state. This canary created such state, so its safe
client version remains `0.4`; rollback means restoring the server and Datawatch
process, not downgrading the client.

---


### The 0.5 graph — 2026-11-16

The workspace resolves `galata-vault 0.5.0` from crates.io. The same commands,
on the tree as it was the moment before the bump and the moment after:

```
                                      0.4, today    0.5 graph     change
  workspace union                         489           489           0
  galata-datawatch --features bin         337           337           0
  galata-vault alone                      268           268           0
  galata-datawatch-vault                  478           478           0
  marginal over datawatch `bin`           149           149           0
```

0.5.0 changes what `gv` and the SDK do, not what they link: the lockfile's
only change is the vault's own version. The `bin` tree is two packages larger
than on 2026-09-23 (`335 -> 337`), from work since that touched no vault
crate, and both were already inside the vault-backed tree — so the marginal
figure fell from 151 to 149 without the wall moving. The 0.4 column is
re-taken today for that reason: comparing against September's would have
credited the vault with a change it did not make.

## The third wall — 541 crates to 279, 2026-09-21

A consumer that wants only the tape's schemas — the tower's server is the first,
and it never captures — compiled **541 crates**. It got a runtime, a websocket
stack, an HTTP client and a TLS provider, to read parquet.

```
  galata-datawatch --no-default-features    541  →  279 crates
  transport crates in that tree                     0
  tests still passing with no runtime at all      123
```

This is the same wall the workspace already had twice, one level in:

```
  galata-wire    may not link a columnar format   (everything names events)
  galata-broker  may not link a store             (everything reads the stream)
  galata-datawatch, capture off: no transport     (everything reads the tape)
```

The line is **does this need a runtime**. The record, the tape, replay, the
calendar, configuration, the venue seam and every adapter's `wire` and
`normalise` are outside it. That the *seam* is outside is not a new decision —
its documentation has said so since Tier 1: *a fact that needs a runtime to
state is a fact that cannot be asserted in a test.* The feature is that sentence
enforced by the build.

`check-no-transport.sh` asks **cargo**, not the manifest, because a feature
nobody verifies stops gating anything the first time a module forgets its `cfg`.

### A guard fragility this exposed, and it is worth writing down

Four guards read each file only as far as its first `#[cfg(test)]`, matching
that **literal string**. Gating a test module on a feature as well —

```rust
#[cfg(all(test, feature = "hyperliquid"))]
mod tests {
```

— is legitimate, and it made the literal disappear. Three guards silently began
scanning test code and went red on fixtures that were never violations.

They failed *loudly*, which is the good case. The bad case is the mirror image:
a guard whose marker moves and which then scans **less** than it should, passing
while checking nothing. All four now match any `#[cfg(...)]` whose predicate
mentions `test`.

The lesson is narrow and real: **a guard that keys on an exact string is a guard
with a silent failure mode**, and the thing that caught this was
`test-guards.sh` refusing to plant into a tree that was already red.

## Robinhood Chain, measured against the live chain — 2026-09-21

Chain **4663**, Arbitrum Orbit, settling to Ethereum. The public endpoint
`https://rpc.mainnet.chain.robinhood.com` needs no key, keeps no archive and
offers no SLA.

### A timestamp names nine blocks

**This is the finding that decides the design.** Twenty consecutive blocks
carry **four distinct timestamps**:

```
  1789978217  →  blocks 68642966 … 68642974     nine blocks
  1789978218  →  blocks 68642975 … 68642983     nine blocks
```

Block timestamps have one-second granularity and the chain produces about nine
blocks a second. The predecessor pages history by bumping `last_micros + 1ms`;
here that asks for *everything after the second the last block was in*, and
**eight blocks in nine disappear** — silently, because the venue answers every
such request correctly.

Not a risk to be mitigated. Arithmetic. `Source::Cursor` over block numbers is
the only correct shape, and `Cursor::Block { first, last }` has been in the
segment store since Tier 0 waiting for it.

### Two frontiers, and the quoted figure is the wrong one

Read within a minute of each other:

| tag | block | behind head | behind in time |
|---|---|---|---|
| `latest` | 68,642,714 | — | — |
| `safe` | 68,634,888 | 7,826 | 13.1 min |
| `finalized` | 68,631,036 | 11,678 | **19.6 min** |

The roadmap said *"the finalized block (~13 min)"*. **13 minutes is `safe`, not
`finalized`** — and `safe` can still be reorganised under a fault, so a bound
taken there can move backwards, and a bound that can move backwards is not a
bound. `Frontier` offers `Head` and `Finalized` and deliberately does not offer
`safe`.

Capture follows the **head**, because a block later reorganised away still
*arrived*, and the record records arrivals. The reader is bounded by finality.
Two questions, two answers — the same split as *the archive is a record, the
tape is a cache*.

### The ERC-721 trap is real, and it is 3% of transfers

Over three hundred blocks:

```
  4,362 logs carry the ERC-20 Transfer topic0
    4,239  three topics   ERC-20
      123  FOUR topics    ERC-721, which shares that topic0
```

The fixture captured for the test has `"data": "0x"` — **empty**, because an
ERC-721 keeps its token id in `topics[3]`. Decoded as ERC-20 it yields an
amount of **zero** and a transfer that never happened. Nearly three percent of
transfers, every one a plausible-looking zero.

Refused by **arity**, which is a property of the log, rather than by a contract
allow-list, which is a second thing to maintain.

### And the decoder was right where I was not

The first test asserted an amount of `0.0987`, computed by eye from
`0x015fb7f9b8c38000`. The decoder said `0.099`. The decoder was right — the
value is 99,000,000,000,000,000 exactly.

Worth recording because the failure mode is the dangerous direction: a fixture
whose expected value was guessed is a fixture that tests the guess. The
assertion now carries the full raw integer as well as the scaled decimal.

## The one absence that can be proved — 2026-09-21

Every gap this system writes is **inferred from an event it witnessed**: a
session lost, a crash, a restart. None is inferred from silence, because on a
stream *nothing arrived* and *nothing happened* are the same picture. That is
invariant 3.

A chain reorganisation is the single exception in the whole design. When the
chain replaces a block, the rows captured from the old one describe something
that **provably did not happen**, and the proof is two hashes at one height.

### Detection costs nothing, because the evidence was already fetched

```text
  captured:  … ─[A]─[B]─[C]
  arriving:           [D] parentHash = C   the chain agrees
  arriving:           [D] parentHash = X   X is not the C we hold — a fork
```

Every block carries its parent's hash. The alternative — remember hashes,
re-fetch them, compare — costs a request per block to learn the same thing
later. Linkage knows at the moment the replacement arrives, which is as early as
it can be known.

**Verified against the real chain**: six consecutive blocks, real hashes, every
`parentHash` linking to its predecessor, and the detector silent throughout.
That test matters more than the positive one — a detector whose cost of being
wrong is *a false alarm on every block* has to be shown staying quiet.

### What is deliberately not claimed

- **A first sight is not a fork.** A trail with nothing to link against cannot
  tell one from the other, and claiming one would be an inference dressed as a
  proof — in the one module whose entire value is that it does not infer.
- **The depth is not guessed.** An arriving block names only its parent, so the
  claim is exactly what the evidence supports: *this height changed, here are
  the two hashes.*
- **Rows from orphaned blocks are not deleted.** Those bytes arrived, and the
  record records arrivals. The reorganisation is a second fact recorded beside
  them. Deleting would make the record a thing that changes, which is the one
  property it must not have.

### And one false alarm avoided by asking

Nodes disagree about hex case. A comparison that was case-sensitive would report
a fork because one node said `0xAA` and another `0xaa` — on every block. The
comparison is case-insensitive and there is a test that says why.

## The seam abstracted framing, not transport — again — 2026-09-21

Worth recording because it was **diagnosed, written down as the thing to avoid,
and then done anyway.** The original exploration said of the predecessor:

> its capture loop opens a websocket directly, so `subscribe_frames` and a
> keepalive are baked in as assumptions. Two of the three venues on this roadmap
> are polled or cursor-driven, for which both are meaningless.

and concluded `Source` should be introduced now rather than retrofitted. The
`source` **module** was introduced in Tier 1. The **seam was not**:

```
  Adapter::channel_of         a websocket concept
  Adapter::subscribe_frames   a websocket concept
  Adapter::keepalive          a websocket concept
  Capture::run                constructed StreamSource unconditionally
```

Expressed through that trait, a chain adapter must answer an empty frame list
and a `Keepalive::None` — values that are not *false*, they are **meaningless** —
and a loop acting on them opens a socket and sends it nothing.

### The fix, and why `Option` rather than defaults

```rust
fn transport(&self) -> Transport;                     // Stream | Cursor
fn streaming(&self) -> Option<&dyn Streaming> { None } // the subscribing half
```

Defaulted `subscribe_frames` returning `Vec::new()` would have compiled just as
well and been worse: an empty list is **an answer a loop will act on**. `None`
is not, and the caller has to say what it does about it.

`Transport` is an enum rather than a trait object because the set is closed and
the loop has to match on it regardless — a stream loop and a cursor loop are
genuinely different programs, and pretending otherwise is how a chain adapter
would end up with a keepalive.

### The result

`RhChain` is an `Adapter` with **no subscription method at all** and a
`transport()` that carries the RPC endpoint, chain 4663, the block paging and
the measured finality lag. There is a test asserting `streaming().is_none()` —
which, before this change, was not a thing that could be true.

`Capture::run` now refuses a non-stream transport by name rather than opening a
socket for it.

### And the third wall caught a layering mistake, not a dependency one

`Transport` is a pure declaration, but it was written referencing `BlockPaging`
from the `source` module — which is behind the `capture` feature. The build with
that feature off refused it.

The guard was right and the placement was wrong: **how a provider serves ranges
is a declaration about a venue**, like a bar width or a rate limit. Only the
*fetching* is transport. The whole module moved from `source/cursor.rs` to
`venue/chain.rs`, where nothing in it needs a runtime — which was already true,
and was why it compiled.

Worth noting because the wall was built to stop a *reader linking a websocket
stack*, and what it actually caught first was a module in the wrong layer. The
same mistake wearing a different hat.

## The cursor loop, against the live chain — 2026-09-21

A minute of capture from Robinhood Chain's public node, rebuilt and queried:

```
  32 payloads → 96,512 rows in 2 segments (0 unparsed)

  venue     ticker      rows   first_block   last_block   transactions   venue_times
  rh-chain  TOKEN0BD7  47,311   67,883,240   67,915,239        36,204             0
```

**`venue_times: 0` is the point.** The column is a count of non-null venue
times, and it is zero by design: a `getLogs` response cannot know per-block
timestamps without a call per block, so none was invented. The block number is
there instead, so the time is recoverable. A query proving a negative is a
better assurance than a comment claiming one.

Mints split 24,501 issuances against 24,700 redemptions, with exact decimal
totals — the numbers crossed JSON, parquet and DuckDB without a float anywhere.

### The run found a defect the tests could not

The public node rate-limits, and the first run met it:

```
  15 × {"code":429,"message":"Too Many Requests"} in 40 seconds
```

The loop behaved correctly — it failed the pass, **did not advance the cursor**,
and kept going, which is the invariant that stops a retryable hole becoming a
permanent one. But it retried at the declared pace of 500 ms, which is precisely
what provoked the refusal. **A rate-limited loop that does not slow down never
recovers**, and adds load to a node already saying stop.

The remedy for being told to slow down is to slow down. The same `Backoff` the
reconnect path uses:

```
  before   15 refusals in 40 s
  after     4 refusals in 60 s
```

A pass that got anywhere clears the penalty; one refused throughout keeps it.
No test would have found this — it needs a real provider with a real opinion
about how often it wants to be asked.

## Three venues, three different answers about silence — 2026-09-21

rh-crypto completes a set, and the set is the interesting part:

```text
  stream   a quiet market and a dead socket look identical, because
           NOTHING HAPPENED either way
           → never infer a gap                              invariant 3

  chain    the chain hands back a different block at a height we recorded
           → PROVE the gap                                  two hashes

  poll     we asked at 12:00:05 and nothing came back
           → BOUND the gap                                  exactly one cadence
```

The poll is the case where **our own action supplies the missing half**. A
stream cannot tell silence from absence because it did nothing to tell them
apart with; a poll can, because we did something and its failure is an event we
witnessed.

So a poll gap is not a softer `SessionLost`. It is **the only gap in the system
whose width is known** rather than dated from the last thing that happened to
arrive.

Three decisions fell out of writing it, each with a test:

- **Three consecutive failures are one gap three intervals wide**, not three
  gaps. Three claims where there is one fact would make a consumer count an
  outage three times.
- **Nothing is claimed before the first answer** — the same rule as a
  first-ever start, for the same reason: a gap back to the beginning of time is
  not a fact.
- **A clock that went backwards claims nothing.** A gap that runs backwards is
  not a gap, and a system whose clock jumped is not one that should be inventing
  intervals.

### The signature, and where the clock stops being cosmetic

```text
  message = api_key + timestamp + path + method + body
  timestamp = UNIX SECONDS, expiring after 30
  key       = base64 of a RAW 32-BYTE SEED
```

Each of the three documented ways to get this wrong is refused **by name**
rather than discovered as a `401`:

| wrong thing | what it actually is | why naming it matters |
|---|---|---|
| milliseconds | 13 digits where 10 are wanted | fails *every* request |
| 64 bytes | an expanded keypair | the seed is its first half |
| starts with `0x30` | an ASN.1 SEQUENCE, so PKCS#8 | the raw seed is inside it |

*Signature invalid* tells nobody anything. **This is the first place in the
system where a drifting clock does not merely mislabel data** — past thirty
seconds it stops capture entirely, and a `401` from skew looks exactly like a
`401` from a revoked key.

Signing is checked against **RFC 8032 test vectors**, because an implementation
verified only against its own output is a test that a bug and its mirror image
agree. The *message shape* is tested separately, since the vectors cannot know
it.

### What is not verified, and will not be here

**No credentials were obtained and none should be.** The live endpoint has not
been called. Everything above rests on published vectors and the documented
message shape — which is a weaker claim than every other venue in this tree
carries, and is worth saying plainly rather than leaving to be discovered.

## Two venues, one query — 2026-09-21

The Tier 8 exit criterion, and the point of the `quotes` dataset:

```sql
SELECT venue, ticker, bid_px, ask_px, bid_sz, bid_spread, ask_spread
FROM read_parquet('tape/kind=quotes/**/*.parquet') WHERE ticker = 'BTC'
```
```
  hyperliquid  BTC  81213.00  81214.00  15.826  NULL   NULL
  rh-crypto    BTC  81190.50  81235.50   0.500  22.50  22.50
```

Two adapters, two transports — a pushed `bbo` frame and a polled
`best_bid_ask` — **one shape**. And the `NULL`s are the load-bearing part:
they mean *this venue never states it*, not *it was missing*. An exchange
states sizes and no spread; a broker states a spread and one quantity.

Which makes the question anyone actually has into one predicate:

```sql
SELECT venue, ask_px AS pay_to_buy FROM … WHERE ticker='BTC' ORDER BY ask_px LIMIT 1
→ hyperliquid  81214.00
```

The broker's ask is 21.50 higher and its bid 22.50 lower — the spread it
states, visible as the reason rather than inferred from the numbers.

> **Corrected 2026-09-26.** The `22.50` in the spread columns came from a
> fixture that read `sell_spread`/`buy_spread` as price differences. The
> published document defines them as *"the percent difference between the bid
> [ask] and the mid price"*: for these prices, about `0.0277`. The prices and
> the comparison above stand. The spread columns carry the venue's own unit,
> which for rh-crypto is a percentage.

### A documented disagreement, carried rather than resolved

One published description of `best_bid_ask` lists a top-level `price`. A bug
report against a client library says the endpoint **structurally has no
`price` field**.

This tree has been here before: Hyperliquid's `bbo` was documented as
*"functionally equivalent to `l2Book` with `nLevels: 1`"* — true of meaning,
false of shape — and every frame failed to normalise until a live run showed
the real form.

So nothing here requires `price`. The prices relied on are the two
spread-inclusive ones, which are the **tradeable** numbers anyway — what you
would actually pay and actually receive. A field the venue did not state is
**absent**, never zero, because zero is a price.

### Settled from the published document (2026-09-26)

Robinhood's OpenAPI document is embedded in the docs page
`https://docs.robinhood.com/crypto/trading/`, in the page chunk
`_next/static/chunks/pages/crypto/trading-8436f0bde21c73a2dc6c.js`, read on
2026-09-26 (`info.title` "Robinhood Crypto Trading API", no version string).
It settles both disputes. The two secondary sources were describing
**different endpoints**:

| | `/api/v1/crypto/marketdata/best_bid_ask/` | `/api/v2/crypto/marketdata/best_bid_ask/` |
|---|---|---|
| prices from | "our partner market makers", spread included | "our partner exchanges", for fee-tier accounts |
| fields | `symbol`, `price` (the midpoint), `bid_inclusive_of_sell_spread`, `sell_spread`, `ask_inclusive_of_buy_spread`, `buy_spread`, `timestamp` | `symbol`, `bid`, `ask` |
| `symbol` | optional (absent = every pair) | required, `is_api_tradable` pairs only |

v1 has no `quantity` (that belongs to `estimated_price`). The adapter keeps
**v1**: its schema is the one the normaliser reads, and v2 is a different price
source, not another spelling of this one.

**What it did not settle: how a number is spelled.** The document types every
price `number`/`double`. `rizome-dev/go-robinhood` parses strings on purpose.
`Saver05/robinrust` uses a visitor that accepts either. A decoder that took
strings only, as this one did, would archive every poll and then normalise
none if the wire uses numbers. So the decoder now takes either spelling,
keeping the digits verbatim through `RawValue`. `8.119e4` reads as exactly
`81190`, because rust_decimal parses scientific notation as decimal.

**Probing does not settle a path.** An unsigned request gets `400` ("missing
required headers") and a well-formed bogus key gets `401` ("credential … not
found") on `v1`, `v2` and a nonexistent `v9` alike. Authentication runs
before routing, so only a credentialed request can tell the paths apart.

**Unverified against the live endpoint**, which needs credentials. Until then
the shape is a hypothesis with a test, not a measurement — a weaker claim than
every other venue here carries, and the record is the thing that will settle it
when someone does run it.

## The component that judges — 2026-09-21

The status surface was built in Tier 1 to **report and never judge**, on an
argument that named its own missing half:

> A threshold inside the capture process cannot be changed without a deploy,
> and is wrong for the next instrument anyway. The component that judges is a
> different one, and it can be changed without stopping capture.

That different one did not exist, so the decision was half made: capture refused
to judge and nothing else judged either. `galata-watch` is the other half.

### A heartbeat is a claim; a file on disk is a fact

```
  3572 segments in a closed partition (expected at most 64)
    — var/soak4/archive/venue=hyperliquid/kind=candles/date=2026-09-20
  the newest segment is 8706 s old (expected at most 300 s)
    — var/soak4/archive
```

Both findings are true of the real nine-hour archive, and both are **checkable**:
the number, the bound and the path. An alert saying *compaction overdue* makes
somebody go and find out; this has already done that.

All four exit codes verified against real trees: `0` nothing to report (13
partitions, no thresholds declared), `1` findings, `2` bad argument, `3` nothing
to check — and the last is separate on purpose, because *an empty archive* is
what capture having silently stopped looks like.

### The first real run found the watcher's own bug

Against the nine-hour archive it reported **46 overlapping-range findings**, all
false. The cause was mine: it ran the **tape's** layout check against the
**archive**.

Twenty-four gaps written in one flush all carry the same microsecond, so their
segments have identical time ranges — which the tape's rule, *sequence ranges
must not overlap*, reads as forty-six redeliveries. They are nothing of the
kind. The archive distinguishes those segments by **pid and flush sequence**
precisely so that writing many at one instant is legal.

Two stores, two shapes, two rules, and one of them was applied to the other.
The test that now pins it writes two segments at the same instant and asserts
silence.

## "Add a venue later" — checked, and it was not quite true — 2026-09-21

Tier 10 says the `Adapter` seam is an out-of-tree extension point, *"which is
what makes 'add a venue later' true rather than true-if-you-fork."*

That is a **claim about somebody else's repository**, and every adapter in this
tree lives *inside* the crate, where `pub(crate)` is reachable and nobody would
notice. So it was written as a test instead: a fictional venue in `tests/`,
which cargo compiles as **its own crate** and which therefore sees exactly what
a stranger sees.

**It failed on the first run**, and the failure was the point:

```
  error[E0432]: unresolved import `galata_datawatch::sink::testing`
  note: found an item that was configured out
```

`RecordingSink` was `#[cfg(test)]`. An adapter author writing their own venue
had **no test sink at all** — they would have had to write one to exercise the
one path their adapter has to cross. The claim was true for compiling and false
for *testing what you compiled*, which is the half that matters.

It is now behind a `testing` feature: available to a stranger, absent from a
production build. Three tests pass — the venue compiles from the public API
alone, reaches `ingest`, and boxes as the `dyn Adapter` the loop holds.

### And the fix broke the third wall, which said so immediately

Reaching the feature from `tests/` needs the crate to depend on **itself** with
`testing` on. Written the obvious way, that dev-dependency carries **default
features** — so a `--no-default-features` build got the transport back through
its own test dependency, and `check-no-transport.sh` went red:

```
  check-no-transport: with capture off, these link anyway:
    tokio  reqwest  rustls  hyper  tungstenite
```

`default-features = false` on the self-dependency fixes it. Worth recording
because the guard was written to catch *a module forgetting its `cfg`* and what
it actually caught, twice now, was something subtler: first a module in the
wrong layer, now a dependency edge that goes in a circle.

## The publishing order, from the dry runs

```
  galata-wire       dry-run CLEAN
  galata-segments   dry-run CLEAN
  galata-broker     cannot verify — galata-wire is not on crates.io
  galata-datawatch  cannot verify — galata-broker is not on crates.io
```

The last two are **lockstep ordering, not a defect**: `cargo publish` verifies
against the index, and the index has neither of the first two yet. Nothing can
be done about it except publish in order, and that is a decision for whoever's
name is on the registry account — publishing is irreversible and outward-facing.

The roadmap's suggestion that `galata-segments` could go **early** is supported
by this: it is standalone, it dry-runs clean today, and real users would find
the cursor API's rough edges while the version still costs nothing to change.

## A defect a test fixture walked into — 2026-09-21

Writing the `--replace` test needed an archive that **grows between two
rebuilds**, which is what a scheduled retry sees. The obvious fixture reopened
the archive and appended one payload. It failed, and the reason is a real
defect rather than a fixture problem.

```rust
pub fn next_seq(&mut self) -> u64 { let seq = self.next_seq; self.next_seq += 1; seq }
```

`Archive::open` sets `next_seq: 0` and **nothing ever reads it back from disk**.
So every restart hands out sequences starting at zero, colliding with the ones
already written.

### Why that matters beyond a fixture

The tape's `stream_seq` is documented as *"the road back from any row to the
bytes they came from"*. After one restart, two different archived payloads carry
`seq = 0`, and two tape rows point at both. **The road back forks.**

The archive itself is unharmed — its segments are named by *receipt time* and
the `seq` column only joins a failure row to its payload within one flush. It is
the **provenance claim** that is false, and only after a restart, which is why
nine hours of soak never showed it.

What is *not* broken, and worth stating so the scope is clear:

- Segment names do not collide. One rebuild reads a whole range and commits one
  segment per partition, so two payloads both numbered 0 land in the same file.
- `(recv_micros, stream_seq)` together are still near-unique, and both columns
  are on every tape row — so the road back exists, it is just not the one
  column the documentation names.

### Fixed, and the fix was decided by a guard

Three options, and one of them was ruled out by a rule already in the tree.

**Resume from disk** — the archive is partitioned by receipt time and indexed by
nothing else, so finding the greatest sequence means opening files, on every
boot, across a tree that reaches 22,000 segments in three hours.

**Seed inside `Archive::open`** — *it cannot*.
`scripts/check-clock-discipline.sh` forbids a clock read below the loop, and the
reason is the sharp one: a real `now()` in a helper does not make a test
**fail**, it makes the test **stop asking**. So the seed is handed down, which
is the shape this codebase already has.

**Amend the claim to name both columns** — `(recv_micros, stream_seq)` really is
near-unique and both are on every row. But the bus carries `Envelope::seq`
*alone*, so the claim would have to be weakened exactly where it is hardest to
use.

So: the loop seeds the archive from the clock it already reads, in microseconds.
Monotonic across restarts because time moves forward; unique unless two
processes open one archive scope in the same microsecond, which one process per
venue already rules out; and **no counter in a file**, because a counter on disk
is a second source of truth that can be deleted while the data stays — which is
this bug wearing a hat.

### Verified on two real restarts

Two captures against the live venue, twenty-five seconds each, then one rebuild:

```
  2,337 payloads · 2,337 distinct sequences · 0 collisions
  lowest 1789983568056379 · highest 1789983594381915
```

The first query tried was `count(*) - count(DISTINCT stream_seq)` over the
**tape**, which reported 33,053 collisions and meant nothing: one payload
legitimately becomes many rows — a walked candle page is 5,001 of them sharing
one sequence, which is the whole point of the column. The question is whether a
**payload** sequence repeats, and the archive is where payloads are.


## `status.<venue>` on the bus — 2026-09-21

Tier 4 said the snapshot rides its own subject root on a timer. It was written
to a **file** and went nowhere else, so a dashboard watching a fleet had to read
every host's disk.

Verified against a real `nats-server`, a second process holding `status.>`:

```
  status.hyperliquid
    "connection": "connected"
    "subs_held": 24
    "buffered": 66
    "sink_dropped": 0
```

and the local file unchanged beside it, still written **first** — because the
surface that reports a broker outage must not be a publish. Same shape as
archive-before-normalise: the thing that survives goes first.

### One channel, because backpressure is one decision

Status and events share the bounded queue and the drop counter. Two queues would
mean two capacities and two answers to *what happens when the broker is behind*,
and the interesting case is exactly when both are backed up at once. A dropped
snapshot is the least costly thing in that queue, because the file on disk still
has one.

### The first subscriber attempt failed, correctly

```
  Error: NotAnEnvelope("missing field `address` at line 234")
```

The example asked for `status.>` and decoded what arrived as an `Envelope`. A
status snapshot is **not** one — it is a report about a *process*, not an
observation of a *market* — and the decoder did exactly what it is built to do:
*a message that will not decode is an error, never a skip.*

Worth recording because the failure was the design working. A decoder that
shrugged and skipped would have shown an empty dashboard and no reason for it.

## The third transport is driven — 2026-09-21

Three shapes were designed; two were driven.

```
  Stream   Capture::run          hyperliquid, nine hours live
  Cursor   Capture::run_cursor   rh-chain, 47,311 transfers
  Poll     Capture::run_poll     ← this
```

`Cadence` knew how to bound a gap, `Credential` knew how to sign and
`best_bid_ask` knew how to normalise. Nothing asked anything, and **an answer
nothing exercises is an answer nobody has checked.**

### Every poll is archived, including the boring ones

A five-second poll against a market that has not moved returns the same two
prices. The tempting optimisation is to notice and skip it.

No. The record records **arrivals**, and *we asked at 12:00:05 and the venue
said 81190.50/81235.50* is an arrival. Collapsing identical states at capture
time destroys the difference between **the price did not move** and **we did not
ask** — which is precisely the difference the bounded gap exists to preserve.
Collapsing is a projection's job, where it is reversible.

### Consecutive failures widen one gap

Tested: three failures after one success produce gaps that all start at the last
successful poll and each end later. Not three gaps — three claims where there is
one fact would make a consumer count an outage three times.

And the gap is in the **record** before it is on the wire, checked by looking
for `kind=gaps` on disk rather than by trusting the sink.

### Throttled backs off; unreachable does not

`429` means *we asked too often* — ours to fix, and it gets worse if we keep the
rate. A venue that is down is not ours and does not improve by waiting longer.
`GapCause` keeps them apart so a consumer can tell *we were rate-limited* from
*the venue was down*: different facts, different remedies.

### A test suite people would have started skipping

The first run of these five tests took **15.15 seconds** — the loop was sleeping
real time at a five-second cadence. `#[tokio::test(start_paused = true)]`
auto-advances tokio's own timer:

```
  15.15 s  →  0.12 s
```

Worth recording because the failure mode is social rather than technical: a slow
test is one people run less often, and a test nobody runs is a guard that has
quietly stopped guarding. The same reason `check-all` exists at all.

## `allow: []` means allow everything — reproduced — 2026-09-21

The predecessor shipped an inverted permission table and recorded what failed to
catch it: review, unit tests, and `nats-server -t`. **All three were checked
again here, and all three still miss it.**

Same probe, two tables, a real `nats-server`:

| table | `nats-server -t` | what capture did | server log |
|---|---|---|---|
| `subscribe: { allow: [] }` | **valid, exit 0** | **received `markets.hyperliquid.BTC.quotes`** | nothing |
| `subscribe: { deny: [">"] }` | valid, exit 0 | heard nothing | `Subscription Violation` |

```
  VERDICT: FAILED — capture received markets.hyperliquid.BTC.quotes,
                    which it is denied
```

`allow: []` reads as *allow nothing* and means **allow everything** — an absent
restriction rather than a total one, which is the exact inverse of what a
component granted no rights should have. So *nothing* is spelled `deny: [">"]`.

### The probe had to publish, or it proved nothing

The first version of this test asserted only *capture heard nothing in three
seconds*. Under the **inverted** table that also passed — because nothing had
been published. A false negative that would have certified the broken table.

The probe now publishes a real message first, on a subject capture is granted
under **both** tables, so the two halves differ only in the thing being tested.
*I did not see any data* is not evidence of a denial; the server's own refusal
is.

### What the guard cannot do

`nats-server -t` calling the inverted table valid is the whole reason this
verification loads a running server. **A generated permission set that has never
been loaded into one is a decoration** — and a unit test asserting the string
`deny: [">"]` only checks that the renderer does what the renderer was written
to do.

## A raw token amount is not a share count — 2026-09-21

ERC-8056 applies a corporate action by updating a **display multiplier** rather
than minting, burning or migrating tokens:

```
  underlying shares = raw amount × uiMultiplier ÷ 1e18
```

Asked of the live chain, contract by contract:

| contract | symbol | `uiMultiplier()` |
|---|---|---|
| `0xd0601ce…` | **NVDA** | **1.0007751591646306** |
| `0x4a0e65a…` | SPCX | 1.000000 |
| `0x0bd7d30…` | WETH | reverts |
| `0x3429ddc…` | RSTOCK | reverts |

**NVDA's multiplier is not one.** A corporate action has already been applied,
so:

```
  1000 raw tokens  →  1000.775 underlying shares
  understated by      0.0775%
```

Every raw amount this system records is correct as *tokens* and wrong as
*shares*, by a factor that changes and has changed once already. Nothing in the
record is wrong — raw is what arrived — but a consumer summing those amounts and
calling them shares is, silently, and more so after each corporate action.

### Two things this measurement corrected

**The contract being captured was WETH.** The rh-chain demonstration earlier in
this tree captured `0x0bd7d30…` as `TOKEN0BD7`, which turns out to be **WETH**
and not a stock token at all. The capture was correct; the label was ignorance,
and asking the contract its own symbol is what settled it.

**The update event could not be named.** Four candidate signatures for
`UIMultiplierUpdated` were hashed and searched against 50,000 blocks of the NVDA
contract. **None matched.** So nothing listens for an event it cannot name: the
multiplier is **polled** and recorded with the moment it was read, which is
honest about the update itself not having been witnessed.

### `None` is not `1.0`

Most contracts here revert on the call. Recording `1.0` for them would claim
they implement the standard and are currently unscaled. They do not implement
it, and *this is not a stock token* is a different fact from *this multiplier is
one*.

### And a hand-typed constant was wrong, again

The test fixture's hex was converted by hand and decoded to
`1.000838949559649155` — close enough to look right, wrong by 64 parts per
million. It is now derived from the measured integer.

**Second time in this tree** a hand-computed expectation disagreed with correct
code, after the `0x015fb7f9b8c38000` decimal. The rule that follows: a fixture
whose value was guessed is a fixture that tests the guess.

### It is recorded during capture — end to end, live

A 30-second run against the public node with two contracts declared, then a
tape rebuild and a join:

```
$ galata-datawatch rh-chain                 # 30 s, no broker
$ galata-tape-rebuild rh-chain 2026-09-21
  12 payloads → 37791 rows in 3 segments (0 unparsed)
```

```
┌────────┬──────┬───────────────┬──────────────────────┬────────┬──────────────────────┐
│ ticker │ base │ contract_type │      tick_size       │ active │    ui_multiplier     │
├────────┼──────┼───────────────┼──────────────────────┼────────┼──────────────────────┤
│ NVDA   │ NVDA │ token         │ 0.000000000000000001 │ true   │ 1.000775159164630595 │
│ WETH   │ WETH │ token         │ 0.000000000000000001 │ true   │ NULL                 │
└────────┴──────┴───────────────┴──────────────────────┴────────┴──────────────────────┘
```

`NULL`, not `1.0`, survives all the way into the tape — the distinction the
module exists for is the one a consumer actually sees.

The join, over the same thirty seconds of real transfers:

| ticker | transfers | raw tokens | underlying shares |
|---|---|---|---|
| NVDA | 3,406 | 2330.930470173899256393 | 2332.737312289967 |
| WETH | 19,540 | 7270.635273220536073464 | 7270.635273220535 |

**1.81 shares in thirty seconds**, on one contract, from a multiplier that is
1.0008. That is the size of the error the record no longer forces on a
consumer.

### The join overflows without a cast

The obvious query fails:

```
Out of Range Error: Overflow in multiplication of DECIMAL(38)
  (189645268612509304019 * 1000775159164630595)
```

Both columns are `DECIMAL(38, 18)`, and DuckDB will not widen past 38 digits to
hold the product of two of them. `cast(ui_multiplier as double)` is what makes
it run — which is fine *here*, because the multiplier has 18 significant
digits and a double holds 15, and the shares are a display quantity. It would
not be fine for the amount. Recorded because whoever writes this join next will
hit it, and the fix that first comes to mind — casting the amount — is the
wrong one.

### The cadence is an hour, and that is a staleness bound

No update event exists to subscribe to, so a corporate action is learned when
the next read happens and not before. An hour bounds that; it does not shorten
it. The read runs **before the first block of a pass**, not after, so a
multiplier is never younger than the amounts recorded against it.

Three requests per instrument per hour, against a node that refused ranges
fifteen times in forty seconds under a tighter pace.

### What the chain cannot say about an instrument

`Instrument` has fields describing an order book and this venue has none, so
each is filled from what a token contract knows rather than left to a default:

| field | value | why |
|---|---|---|
| `tick_size`, `lot_size`, `min_size` | `10^-decimals` | the only increment a contract has; `contract_type = token` says it is a quantity, not a price |
| `quote` | empty | a token contract prices nothing. USDG is a fact about a *trade*, recovered by pairing transfers in one transaction — not about this instrument |
| `hours` | `continuous` | the record shows transfers at every hour; the assumed Sun 18:00–Fri 17:00 ET window was already disproved for the `xyz` instruments |
| `venue_index` | `NULL` | a chain addresses by contract, never by position in a list |
| `active` | did it answer at all | a contract that answers nothing is not one we can call listed |

## A provider URL is the credential — 2026-09-21

A keyed RPC provider puts its key in the **path**:

```
  https://arb-mainnet.g.alchemy.com/v2/<KEY>
  https://<slug>.arbitrum-mainnet.quiknode.pro/<TOKEN>/
```

so the widespread remedy — strip the query string — protects nothing here.

**Measured, reqwest 0.13.5**, a failed POST to a URL carrying a key in both
places:

| formatting | what it says |
|---|---|
| `Display` | `error sending request for url (https://…/v2/SUPERSECRETKEY123?api_key=ALSOSECRET)` |
| `Debug` | the same, plus `url: "…"` as a field |
| `without_url()` `Display` | `error sending request` |
| `without_url()` source chain | `client error (Connect) \| dns error \| failed to lookup address information…` |

**Redaction costs nothing diagnostic.** The source chain — the part that says
*why* — survives intact. The only thing lost is the URL, which the operator
configured and already knows.

### Where it would have leaked

| site | what it did |
|---|---|
| `ChainError::Http` | formats `{source}` — reqwest's Display, with the URL — and the cursor loop logs it on **every** refused range. The same loop already recorded fifteen refusals in forty seconds. |
| `ChainError::WrongChain` | interpolated the URL by hand, and it is the error that fires when a provider is *misconfigured* — precisely when the URL is freshly pasted |
| `FetchError::{Http,Status}` | a `url: String` field in the message |
| `SourceError::Connect` | the same |
| `capture/run.rs` | `tracing::warn!(url, …)` on a failed connect |

Five sites, none of which held a secret **yet**.

### And the redaction made a refusal worse before it made it better

With the URL gone, the top line of a failed boot was:

```
  the provider refused: rh-chain eth_chainId: error sending request
```

DNS, TLS and connection-refused are indistinguishable there. `acct` returning a
`Result` prints an error's `Debug` and nothing beneath it, and
`CaptureError::Provider(e.to_string())` had already flattened the chain away.
Both fixed — the binary prints causes, and `Provider` carries them:

```
  the provider refused: rh-chain eth_chainId: error sending request:
    client error (Connect): dns error: error resolving DNS:
    failed to lookup address information: nodename nor servname provided
```

**The lesson is the general one:** a redaction that removes a line's only
content has to put the real content back, or the next person disables the
redaction to debug something.

### The variable name, not the host

A held endpoint renders as `the provider named by GALATA_RHCHAIN_RPC_URL`.

Not the host: QuickNode puts an identifying slug in the **hostname**, so
"scheme + host" is a rule that is right for Alchemy and wrong for QuickNode.
Not `<held>`: that says a thing is hidden, where the variable name says where
to look — and it is already committed in the configuration file.

### There is no `rpc_url` field, deliberately

Only `rpc_url_var`. A field that accepted a URL would sit one `_var` suffix
away from the safe one, in a committed file. A named variable that is **unset
refuses** rather than falling back to the public node, because a silent
fallback is how a process runs for a week against a provider nobody chose:

```
$ galata-datawatch rh-chain
GALATA_RHCHAIN_RPC_URL is not set. Nothing connects anonymously, and no
default is invented
```

### The rule is absolute because an exception is uncheckable

`Stream` and `Poll` endpoints are compiled-in public addresses that could
safely print. They became `Endpoint` anyway. A guard that said *no URL in an
error message, except the ones that are fine* is a guard nobody can run — and
the exception is where the next keyed URL gets added.

`check-endpoint-reach.sh` holds three rules and each was watched failing on its
own plant: a URL in an `#[error]` message, a `reqwest::Error` stored without
`without_url()`, and `expose()` called outside a connect site.

### One adjacent hole, closed while here

A NATS URL may carry `nats://user:pass@host`, the broker's password already has
a variable of its own, and the connect line logs the URL. Userinfo in
`broker.url` now refuses at load — and the refusal **does not echo the URL**,
since a refusal that exists to keep a credential out of a file should not print
it.

## A reorganisation now supersedes what it contradicts — 2026-09-21

`Event::Reorg` has been recorded since Tier 7 and **nothing acted on it**. Two
things were missing, and each made the other useless.

### The cursor did not rewind

It published the reorganisation and kept advancing, so the rows for a replaced
range were the *old chain's* and nothing ever replaced them. The record held a
claim it had itself already contradicted.

Published indexers — Envio, QuickNode Streams, the reorg-safety trackers —
converge on one answer: **mark superseded, rewind to the divergence, re-index
forward, never hard-delete.** The first and third are this tree's shape
already: the archive is append-only and the reorg row is a fact *about* the
record rather than an edit *to* it.

So the cursor now goes back to `from_block - 1`. The trail already dropped the
replaced heights, so no second reorganisation is invented for the same blocks.
The re-read is **bounded by finality — 11,678 blocks, about twelve
thousand-block ranges at worst — and reported rather than capped**, because a
cap would silently leave part of a replaced range unread, which is the failure
the rewind exists to prevent.

### Which makes the join need two clauses

Once the cursor rewinds, the same blocks appear twice:

```
  seq  block  what
  ───  ─────  ────────────────────────────────────────────
  100   4100  transfer          ← old chain
  101   4101  transfer          ← old chain
  150      —  REORG 4100..4101  ← the divergence is recorded
  151   4100  transfer          ← new chain, SAME BLOCK
  152   4101  transfer          ← new chain, SAME BLOCK
```

A block-range test alone marks all four superseded. The rule is:

```
  reorg.from_block <= row.block <= reorg.to_block
  row.stream_seq   <  reorg.stream_seq
```

**The sequence clause is what makes the rewind safe, and the rewind is what
makes the sequence clause necessary.** Neither works alone — which is why both
landed in one change.

Verified in DuckDB over the documented query, which gives the same answer as
the Rust join:

```
┌───────┬────────────┬───────────┬───────────────┐
│ block │ stream_seq │   note    │ superseded_by │
├───────┼────────────┼───────────┼───────────────┤
│ 4099  │ 99         │ untouched │ NULL          │
│ 4100  │ 100        │ old       │ 0xaa          │
│ 4101  │ 101        │ old       │ 0xaa          │
│ 4100  │ 151        │ new       │ NULL          │
│ 4101  │ 152        │ new       │ NULL          │
└───────┴────────────┴───────────┴───────────────┘
```

The SQL lives beside the implementation as `reorg::AS_SQL`, with a test
asserting it states both clauses — a second implementation of a rule does not
fail when it drifts, it disagrees.

### Derived, never a column

A `superseded` column would have to be written by editing rows already durable,
which this store does not do. Deriving costs nothing: `kind=reorgs` is the
smallest dataset in the tree.

It is also **honest about time**. A row is superseded *as of the
reorganisations known so far*. A stored column reads as a permanent property;
a derived one reads as what it is.

### Found while writing the consumer

**A tape that has never reorganised has no `kind=reorgs` partition, and the
bounded view refuses a scope with no frontier** — correctly, since it will not
invent one. So the join's first act is to check whether that directory exists
at all, and say *this venue has never recorded a reorganisation* rather than
printing a zero. Run against the live capture:

```
0 reorganisation(s) in the window
transfers: 22946 rows
nothing to join — this venue has never recorded a reorganisation
```

Which is the right answer, and not the same as *every row is confirmed*. A row
no reorganisation contradicts is only one no **known** reorganisation
contradicts, and the trail sees only the blocks capture actually asked for.

## The codec, settled on this tree's own bytes — 2026-09-21

Two constants carried *not measured yet* notes since Tier 0. There are real
segments per dataset now, so both are answered.

`cargo run --release --example codec -- <root>` is the instrument: every
segment under a root, rewritten under each codec, with write, full-scan read
and **windowed** read timed separately.

### The archive — 12 whole `eth_getLogs` responses, 278 MB raw

| codec | bytes | of raw | full read | window |
|---|---|---|---|---|
| uncompressed | 278,821,357 | 100.0% | 28.0 ms | 0.20 ms |
| lz4 | 37,054,667 | 13.3% | 122.5 ms | 0.21 ms |
| **zstd** | **16,192,334** | **5.8%** | 129.1 ms | 1.50 ms |

### The tape — 37,791 typed rows

| codec | bytes | of raw | full read | window |
|---|---|---|---|---|
| uncompressed | 3,215,766 | 100.0% | 4.7 ms | 1.32 ms |
| lz4 | 2,708,773 | 84.2% | 5.5 ms | 1.16 ms |
| **zstd** | **1,564,052** | **48.6%** | 11.6 ms | 1.32 ms |

### What this refutes

The note said:

> `LZ4_RAW` decompresses markedly faster at a worse ratio, which is plainly one
> store's trade and plainly not the other's.

**Both halves fail.**

On the archive lz4 is 5% faster to read and **2.3× larger**. There is no trade.
Whole JSON frames are what a dictionary coder is for, and lz4 leaves most of it
on the table.

On the tape the ratio half is nearly right — lz4 barely compresses, 84.2%,
because the columnar encodings already did the work — but the speed half is
answered by the only column that matters:

**The windowed read is flat: 1.16, 1.32, 1.32 ms.**

A query asks for a minute inside a day, so row-group pruning decompresses one
or two groups. **The decompression rate the note reasoned about is multiplied
by a quantity pruning already made small.** zstd halves the file for nothing a
reader can feel.

The full-scan cost is real — 11.6 ms against 4.7 — but a full scan of the tape
is a rebuild's shape, and the tape is a cache rebuilt from the archive anyway.

So `Zstd` on both, which is what both callers already passed. **The change is
that it is measured rather than defaulted**, and the reasoning that would have
moved it is recorded as refuted rather than left standing to be acted on later.

### What the instrument does NOT resolve

**Write time.** Tape figures swung between runs — 720.9 / 401.5 / 378.2 in one
pass, within 40 ms of each other in another — with no consistent ordering by
codec. Three segments of 1.3 MB are dominated by file creation and the atomic
rename. Recorded as unresolved rather than quoted, because a number from an
instrument that does not resolve it is worse than no number. The archive is the
one place compression is visible in the write: about 87 ms over 278 MB, for 17×
the ratio.

### And the row-group byte bound

`MAX_ROW_GROUP_ROWS` asked for encoded bytes per dataset. From the tape's own
parquet metadata:

| dataset | rows | bytes/row | 16,384 rows ≈ |
|---|---|---|---|
| transfers | 22,946 | 35.47 | 567 KiB |
| mints | 14,843 | 37.55 | 601 KiB |

**567–601 KiB**, sane by any general guidance, and close enough between the two
that a byte bound would change nothing for either. It stays unset — now for a
measured reason instead of an unanswered one.

What would turn it is named: **a wide dataset**. A `book` row is many times a
transfer's width, and the row-count table was measured on `quotes`. The first
partition of real book segments is that measurement.

## The panic boundary costs under 20 ns — 2026-09-21

`ingest` normalises inside `catch_unwind`, and that had been an open question
since Tier 1 on the strength of a Servo profile showing roughly half a hot loop
inside `__rust_try`, `__rust_maybe_catch_panic` and `PANIC_COUNT`.

### The end-to-end instrument cannot resolve it, and that IS the result

`cargo run --release --example unwind-cost` — real archived payloads through
the real chain normaliser, in two shapes, because the concern is a per-*call*
cost and a chain response is 26 MB:

| shape | run 1 | run 2 |
|---|---|---|
| as archived, 10 × 26 MB | +0.25% | −0.96% |
| split, 38,700 × ~800 B | −12.3% | −16.8% |

**The split figures are negative** — the boundary measuring *faster* than no
boundary. It does not make work faster. The variance simply swamps the effect.

### And a harness defect nearly became a finding

The first version ran `caught` first in every round. Across three repeats:

```
  +30.84%    −37.70%    −1.34%
```

**A single run said +30% and looked exactly like the regression the roadmap
feared.** Three runs said it was noise.

Two rules out of that. *One run of a benchmark is a number, not a measurement.*
And a harness that always runs one arm first hands the other a warm allocator —
so the arms now alternate which goes first.

### The figure, from an isolated measurement

Two million iterations of a virtual call returning a `Vec`:

```
  bare 36.3 ns/call   caught 29.2 ns/call   boundary  −7.0 ns
  bare 34.4 ns/call   caught 51.4 ns/call   boundary +17.0 ns
```

**Between −7 and +17 ns per call**, itself within noise and bounded under 20.
Against a normalise of hundreds of nanoseconds that is a fraction of a percent.

The Servo figure is superseded: `catch_unwind` was refactored so LLVM inlines
the try closure into the happy path, making it zero-cost unless a panic is
actually thrown.

### The mitigation is not taken, and that is the decision

The design pre-committed to one *if it proved costly*: wrap a **batch** of
frames rather than each frame. Not taken. Batching means buffering payloads
before normalising, which delays the anomaly a failed parse publishes and makes
one bad payload cost the batch's parses — real complexity and a real
behavioural change, bought for an effect no instrument here can detect.

Refiled in the code from *waiting* to *measured unnecessary*, with the figure.

## Three feature combinations did not build — 2026-09-21

Tier 10 asks for the `Adapter` seam documented as the out-of-tree extension
point. Writing that documentation found two things the documentation would
have been wrong about.

### The README advertised a feature that did not exist

```sh
cargo add galata-datawatch --features rh-chain
```

**There is no `rh-chain` feature.** `hyperliquid` and `rh-crypto` are features;
`pub mod rh_chain;` was unconditional. That command fails — cargo errors on an
unknown feature — so the README's central claim about venues was undeliverable
for one of the three.

Making it real exposed the second thing.

### The combinations between all-on and all-off were never built

`check-all.sh` builds `--all-features` and `--no-default-features`, and
`check-workspace-deps.sh` holds the dependency walls. Nothing built anything in
between, and **three combinations did not compile** — two of which predate this
change and would have failed at any point in the last five tiers:

| combination | what broke |
|---|---|
| `capture` alone | `match` over an `AdapterConfig` with no variants |
| `capture, rh-chain` | `match` over a `History` with no variants |
| `hyperliquid` without `capture` | reached the capture-gated `client` module, twice |

The first two are the same Rust subtlety: **a match through a reference to an
empty enum is not exhaustive**, because unreachability is not inferred through
the reference. The third is the feature split's own claim failing — `wire` and
`normalise` are supposed to be pure and runtime-free, and `client()` and
`funding_page_end` sat outside the gate that says so.

Making `rh-chain` a feature caused none of these. It simply produced
combinations nobody had built.

`check-feature-matrix.sh` now builds nine of them on every `check-all`, and was
watched going red on a removed `cfg`.

### Two guards were keyed too tightly to survive it

Gating the chain meant `#[cfg(all(test, feature = "rh-chain"))]` on a test
module and `#[cfg(feature = "rh-chain")]` in `capture/mod.rs`. Both tripped
guards that were right in spirit and wrong in their pattern:

- **`check-endpoint-reach` and `check-secret-reach` split on a literal
  `#[cfg(test)]`**, so a feature-gated test module was no longer recognised as
  tests — and the failure was *backwards*: the guard went red on an assertion
  written to prove its own rule. Both now match any `cfg` predicate mentioning
  `test`, which `check-venue-boundary` had already learned to do.
- **`check-venue-boundary` greps for a venue's name in quotes**, and a
  `#[cfg(feature = "rh-chain")]` contains one. But a feature name in a `cfg` is
  a **build-time gate, not a runtime dispatch** — the loop still holds a
  `dyn Adapter` and still cannot tell two venues apart. `cfg` attribute lines
  are now skipped.

### And docs.rs would have documented the default features only

Venues are features and docs.rs builds defaults unless told otherwise, so the
page for the crate whose README says *venues are features* would have been
missing one. `all-features = true` and `--cfg docsrs` on all four crates, and
`check-release-hygiene.sh` now requires both.

**The widely-copied incantation for this is obsolete.** Every guide says
`#![cfg_attr(docsrs, feature(doc_auto_cfg))]`; that feature was **removed in
Rust 1.92** and merged into `doc_cfg`, so the build fails with `E0557`. Caught
only by building the docs locally, which is worth doing before publishing
rather than after.

The badges are verified present in the generated HTML for `capture`,
`hyperliquid` and `rh-crypto`.

## `bbo` is 4x the bytes of the book it replaced — 2026-09-21

The roadmap deferred this to a soak: *unmeasured, and possibly larger than the
`l2Book` it replaces.* Both channels, same three coins, one socket, 75 seconds:

| channel | messages | bytes | msg/s | KiB/s | mean |
|---|---|---|---|---|---|
| `bbo` | 1,806 | 257,880 | 24.08 | **3.36** | 143 B |
| `l2Book` | 42 | 64,687 | 0.56 | 0.84 | 1,540 B |

**4.0× the bytes, 43× the messages.** The worry was right.

### Two independent cross-checks

- `l2Book` arrived once every **5.36 s** per coin, against the **5.27 s**
  throttle measured separately back in Tier 1.
- Scaled to six instruments this is 6.72 KiB/s; the 90-second archive capture
  recorded **5.3 KiB/s** for `quotes` across its six — the same number from a
  different instrument on a different market minute.

A figure that two unrelated measurements agree on is a figure.

### The config stated the reason backwards

It said `bbo` *is emitted ONLY when the top of book changes on a block, so its
rate is **bounded** by block cadence and by change* — which reads as an
argument that it is cheaper. **It is not.** The top of book changes far more
often than every 5.27 s, so event-driven is the **cost**.

What it buys is the dataset. `bbo` showed **43× as many distinct tops**; a
snapshot every 5.27 s shows one top in 43 and cannot say what happened between
them. *The top of book as it moved* is what `quotes` is, not a sample of it.

So the choice stands and the reasoning is corrected: **4× the bytes for 43× the
resolution.**

### The bill

```text
  6 instruments, quotes    6.72 KiB/s    567 MiB/day raw
  at zstd 5.8% (measured)                 32.9 MiB/day
                                           5.5 MiB/day/ticker
```

The predecessor's candles were 44 MB/day/ticker. Full-resolution quotes cost
**an eighth of that**, which is what makes the trade easy.

## Tier 7's entry question, closed — 2026-09-21

> Capture rh-chain at the head, or only at finality? Recommended: at the head,
> with the reader bounded at finalized and reorgs written as rows. **Not yet
> confirmed.**

| the recommendation | what holds it |
|---|---|
| capture at the head | `one_pass` plans from the cursor to `eth_blockNumber` |
| reader bounded at finalized | the measured 11,678-block lag on `Transport::Cursor` |
| reorgs written as rows | `Event::Reorg` through the one path |
| …and usable | `crate::reorg` — **which only landed today** |

The last row is why this stayed open rather than merely unticked. **Capturing
at the head means the record holds rows the chain later replaces**, and until
something said *which*, a reader held the contradiction with no way to apply
it. That was the missing piece.

## The decimal rule is now held by the build — 2026-09-21

`Num` is `rust_decimal` with `serde-str`, so an amount round-trips as text and
never through a double. That rule is the oldest in the tree and was held
**entirely by everyone remembering**.

Three ways to break it, none broken today, all now guarded:

| break | why nothing would notice |
|---|---|
| an `f32`/`f64` field in `galata-wire` | the vocabulary crosses the bus, the parquet schema and the HTTP contract — wrong in all three at once |
| `rust_decimal`'s `serde-float` feature | every `Num` serialises through a double with **no type change, no call-site change and no warning** |
| a `Float` arrow column | the tape asserts this in a test, which covers the tape and not `galata-segments` |

The second is the dangerous one. The workspace manifest has always carried a
comment saying `serde-str` *is not a default and is load-bearing*; nothing
checked that the comment was obeyed. `rust_decimal`'s own documentation says
not to enable `serde-float` for precision-critical data, and the guard now says
the same thing in a form that fails.

**A guard is worth writing while the rule still holds.** Afterwards the rows
are written and unrecoverable — a double that has lost digits cannot say which
ones.

The guard also requires `serde-str` to be *present*, not merely `serde-float`
absent. Without it a `Num` serialises as a JSON number, and the loss happens in
the consumer's parser rather than here, which is worse: the bytes this tree
wrote were right.

## Compaction was destroying rows, and the legacy review found it — 2026-09-21

A mechanical diff of the legacy datawatch slice against this tree: **183 of its
254 public names carried over**, most of the rest being trading-system types
the re-cut deliberately dropped — `VenueFill`, `AccountTruth`,
`FILL_ARCHIVE_SCHEMA`. One looked like a real capability: `finish_interrupted`.

It turned out to be **present and better placed** — folded into
`compact_partition`, which removes what a replacement already holds *before*
merging, so resumption is automatic rather than a call somebody has to
remember. An improvement on legacy, not a gap.

But reading that code to confirm it found two defects in it.

### One: an identical range is not containment, and compaction deleted it

`superseded` marked a segment contained by a wider one:

```rust
  w.first <= c.first && w.last >= c.last
```

**`<=` and `>=` alone call an *identical* range contained.** On the archive an
identical range is legal and common — this tree already learned it once:
twenty-four gaps flushed in one microsecond share `[t, t]` and are told apart
by pid and flush sequence. **They hold different rows.**

And `compact_partition` removes the doomed set *before* it merges anything, so
the removed segment was never merged in. Proved with real rows:

```
  two flushes at t=100, 3 rows and 5 rows
  after compact_partition:  3 rows
  assertion failed: left 3, right 8
```

**Five rows of eight, gone from the archive** — the one store that cannot be
rebuilt. `galata-compact` does this today on any partition holding two flushes
that share a microsecond, which the gap path produces routinely.

The fix is strict containment: wider in at least one direction. The cost is a
corner that stays undetected — a compaction interrupted in a partition whose
segments all share one range leaves a replacement with that same range, and
this will not see it. **Failing to spot an interruption costs a duplicate read;
deleting an unmerged segment costs the rows.**

### Two: the sweep walked past a container's first victim

`superseded` is an ordered sweep, which needs a container to be seen before
what it contains. The listing sorts by `(first, last)` **ascending**, so
`[100,199]` precedes `[100,299]` and escaped.

Worse than missing one: compaction would then merge the container back in with
a segment it already held, **doubling those rows**. Fixed by sorting the last
position descending, on a copy — every other caller wants range order.

### And the window before repair is no longer silent

Compaction repairs an interruption on its next sweep. Between the crash and the
sweep, nothing said it was there.

`galata-watch` covers the tape, via `check_layout`'s overlapping-sequence rule.
For the archive it deliberately does not — running the tape's rule there was
this watcher's first mistake, and the real archive found it: those same
twenty-four gaps were reported as forty-six redeliveries.

**That lesson is right and it closed the door on a different check that is
sound.** Nesting is not overlap. Two segments sharing a range is ordinary here;
one *containing* another cannot arise from concurrent flushes at all, because a
writer flushes in receipt order and a tape in sequence order, so segments
written normally abut. `galata-watch` now reports containment on **both**
stores and still reports overlap on only one.

It matters because a rebuild over an un-repaired archive partition doubles
those rows **silently**: the duplicated payloads keep their sequences, so
nothing downstream overlaps either.

## A soak found a livelock in the chain cursor — 2026-09-21

Twenty-five minutes of rh-chain capture beside a healthy hyperliquid one. The
chain stopped advancing:

```
  a range failed from=63352032 to=63353031
    error=rh-chain eth_getLogs: the node said
      {"code":-32000,"message":"logs matched by query exceeds limit of 50000"}
```

**Eighteen times, the same range**, until the process was killed.

The cursor deliberately does not advance past a failed range — advancing turns
a retryable hole into a permanent one, silently. That rule is right for a
timeout or a `429`. **It is wrong for this one**: a 1,000-block span holding
more than 50,000 logs holds more than 50,000 logs on every retry, for ever.

### The node states a row cap, and no block span satisfies it

`MAX_BLOCK_SPAN = 1_000` was documented as *conservative against a public node
that states no limit and enforces one by timing out*. The node does state a
limit, in the error — and **it is a row limit**. A busy stretch of chain
produces more logs per block, so no fixed span is right for both a quiet
stretch and a busy one.

Asked of the live node, on the exact range that hung:

| span | result |
|---|---|
| 1,000 | **refused** — exceeds limit of 50000 |
| 500 | ok, **26,224 logs** |
| 250 | ok, 13,611 logs |
| 125 | ok, 6,120 logs |

**One halving clears it.** The loop was one arithmetic operation away from
carrying on, and instead stood still.

### What changed

The refusal is classified. *Exceeds limit* and *timed out* are narrowable —
less to gather is less to time out on. A `429` is **not**: the range was
acceptable and the request was too soon, which the backoff already answers, and
narrowing there would make *more* requests at exactly the wrong moment.

The span halves on a narrowable refusal and doubles back towards the declared
cap after a clean pass — doubling rather than restoring, because a busy stretch
is a stretch and going straight back would refuse again on the next pass over
the same neighbourhood.

Narrowing has a floor. At one block the provider cannot serve this chain at
all, and capture says so and exits rather than spinning. **A `Gap` would have
been the wrong row**: its bounds are venue time, a `getLogs` response carries
none, and inventing one is what this tree refuses everywhere else.

### The rule the soak illustrates

The cursor's *do not advance past a failure* rule was correct and **incomplete**
— it distinguished failed from succeeded and not retryable from unretryable.
A loop that cannot tell those apart either loses data or stops, and this one
stopped, which is the better of the two and still not right.

## Compaction is transparent to a rebuild — 2026-09-21

The compaction fix above was proved by unit tests on a constructed case. This
is the same code over the soak's real archive.

Two identical snapshots of it. One compacted, one left alone, then both
rebuilt over the same window:

```
  compaction        3,403 segments -> 8
  archive rows      86,384 -> 86,384          nothing lost
  rebuild from A    86,379 payloads -> 151,819 rows, 15 segments, 0 unparsed
  rebuild from B    86,379 payloads -> 151,819 rows, 15 segments, 0 unparsed
  all 15 tape segments                        BYTE-IDENTICAL
```

**A tape built from a compacted archive is bit-for-bit the tape built from the
uncompacted one.** That is the property worth having: compaction is a storage
decision, and a storage decision that changed what a reader sees would not be
one.

### The soak did not reproduce the bug, and that is worth saying

The archive it produced holds **zero** partitions with two segments sharing a
time range, so the row-destroying case never arose here. It needs events
*generated* in one flush — the gap path writes a batch that shares a
microsecond — and this soak had no gaps.

So the real archive validates the fix without exercising the defect. **A clean
run over real data is not evidence that a bug is absent**, only that this run
did not meet it, and the unit tests are what hold that one.

## Four binaries reported compliance for a store they never read — 2026-09-21

Continuing the legacy review. Legacy's `retain` carries a type this tree does
not:

> One root that could not be scanned. **A missing store is a refusal naming the
> path, never an empty sweep that looks like compliance.**

Absent here, in four binaries. Every listing in `galata-segments` answers an
unreadable directory with an empty result — right for a *subtree*, since a
partition that vanished mid-walk is no reason to abandon the others, and wrong
for a **declared root**: no partitions means no candidates, which each binary
reports as *nothing to do* and exits 3.

A mistyped path, an unmounted volume or a permissions change is then
indistinguishable from a tidy store. A retention job on a cron would report
success for ever while expiring nothing.

### And compaction made the typo real

Pointing all four at a nonexistent path, before the fix:

```
  galata-retain        exit 1
  galata-compact       exit 3      ← "nothing to compact"
  galata-watch         exit 1
  galata-tape-rebuild  exit 3      ← "nothing to rebuild"
```

The last two were caused by the second. **`hold` creates the directory it
locks**, so `galata-compact` created the mistyped path — after which it is a
real, empty, perfectly scannable store, and `watch` and `tape-rebuild`
*honestly* agreed there was nothing to do.

So the check has to come before anything that could create a store, which is a
stronger statement than *check first*.

After:

```
  all four               exit 1
  cannot scan …/typo-archive: No such file or directory (os error 2).
  A store that cannot be read is not a store with nothing in it
  the path was not created
```

### The tree already knew

Three guard scripts have said it about themselves since Tier 0, verbatim:

> A guard handed a root it cannot scan reports success forever.
> … refusing to scan nothing and call it ok

It was applied to the scripts that check the code and not to the binaries that
act on the record. `check-scannable-roots.sh` now holds it for the binaries,
and `galata-datawatch` is exempt because capture **writes** its store and
creates it on first run.

### A store that does not exist yet is refused too

A fresh install is a one-time failure that says exactly what to do. A typo is
silent for months. **Nothing can tell them apart from the outside**, so the
noisy reading is the right one.

## A refusal that names one thing at a time — 2026-09-21

The legacy review again, in the reader. Legacy carried `unwritten_scopes`,
*exposed because nothing has happened yet and this venue is missing while the
others are live are different facts, and only the caller knows which one
matters to it.*

The **rule** it supports is carried here and is right: a declared scope that
has written nothing means no bound, not *ignore that one* — which is the
silently-holed read arrived at by a different route. Two things around it were
not.

### The refusal named only the first

`Bound::of` returned on the first unwritten scope it found. A caller with three
misconfigured scopes fixes one, re-runs, meets the next, and repeats — and
determining the full set costs one pass over the listing either way. It now
names all of them.

### And a caller could not ask before opening

Without a way to distinguish *nothing has happened yet* from *this one is
missing while the others are live*, a caller reaches for the filesystem.

**This tree had already done it.** The `superseded` example stats a directory
to decide whether a venue ever recorded a reorganisation:

```rust
  let ever_reorganised = Path::new(&root).join("kind=reorgs").is_dir();
```

That reimplements a rule the store owns, and gets it subtly wrong: **a
partition can exist and hold nothing**, so a directory left behind by a
rebuild that wrote no rows would read as *this venue has reorganised*. The
example now asks `tape::unwritten` and gives the same answer for the right
reason.

The gap was visible in this tree's own code and I wrote that line myself. A
missing query does not announce itself — it shows up as a caller doing the
store's job badly, which reads as ordinary code until something names the
query it should have been.

## `subs_held` said *delivering* and meant *sent* — 2026-09-21

The legacy review reached `capture/subscriptions.rs`, where legacy and this
tree disagree about whether a refusal survives a reconnect. Reading that
argument out found that **neither side of it occurs**, and something larger
underneath.

### The field claimed what the code did not do

```rust
/// How many subscriptions the venue is delivering.
pub subs_held: usize,
```

and the loop:

```rust
for subscription in &convergence.to_subscribe {
    self.held.mark_sent(subscription);
    // This venue confirms by delivering rather than by
    // acknowledging per subscription, so a sent subscription is
    // held until something says otherwise.
    self.held.mark_held(subscription);
}
```

Held on **send**. The surface would read `24/24` even if the venue delivered
none of them — and in the soak it read 24/24 and happened to be right, which is
the worst way for a field to be right.

**The comment justifying it is false.** The soak archived **96
`subscriptionResponse` frames**, each echoing one subscription:

```json
{"channel":"subscriptionResponse","data":{"method":"subscribe",
 "subscription":{"type":"activeAssetCtx","coin":"BTC"}}}
```

This venue acknowledges per subscription. The loop was told it does not — and
it would not have mattered either way, because **neither sending nor being
acknowledged is delivering**.

### Held now means delivering, and it is visible

A payload arriving for a declared `(ticker, series)` is what marks it held. No
seam change: the loop already resolves both from every payload, one line above,
to record coverage.

Watched on a live run, polling the status file every four seconds:

```text
  subs_held  6/24   pairs live  6
  subs_held 17/24   pairs live 17
  subs_held 24/24   pairs live 24
  subs_held 24/24   pairs live 24
```

**Eight seconds of climb**, where before there was an instant 24. The climb is
the information: a subscription the venue silently ignored would stop the count
short and stay short.

### Two outcomes had never occurred

- `Outcome::Pending` — `mark_sent` and `mark_held` ran in the same statement,
  so nothing was ever pending. It is now reachable and means *sent, nothing
  back yet*.
- `Outcome::Refused` — `mark_refused` has no caller outside its own tests.
  Hyperliquid does not refuse: an unlisted coin makes it **hang up**, taking
  every other subscription with it, measured at seventeen disconnections in
  eighteen seconds. That is why the universe check runs before anything
  connects.

Which makes the whole `connection_lost` question — *does a refusal survive a
reconnect?* — **an argument about a state that has never occurred.** Legacy
answered it one way, this tree the other, each with a test, and neither answer
has ever been exercised. Now recorded as that rather than presented as settled:
the first venue that actually refuses a subscription is what settles it.

## The handover lost a second of every instrument, every eight minutes — 2026-09-21

The legacy review reached `capture/session.rs`, where legacy says:

> The replacement is subscribed and delivering. **Only now** may the one it
> replaces be closed.

This tree has the whole state machine, and three separate doc comments
promising exactly that — on `ConnectionPolicy::RotateAhead`, on
`Act::OpenReplacement`, and on `Capture::run`. **The loop did the opposite.**

```rust
Act::OpenReplacement | Act::CloseReplaced => {
    // Reconnecting from the top of this loop opens and
    // subscribes the replacement before this one stops delivering;
    // the handover is therefore covered and publishes no gap.
    self.coverage.handover_completed(now);
    break;
}
```

Both acts collapsed into one, breaking to reconnect **the single socket it
holds** — and `StreamSource::connect` replaces any connection it held, so the
old one closes before the new one exists. `handover_completed` then advanced
every pair's coverage to that instant, which is what suppressed the gap.

### Measured, in the record the soak already had

Hyperliquid rotates every **eight minutes** (`ROTATE_AFTER_SECS = 8 * 60`,
inside a measured lifetime of 10 m 24 s). Arrival gaps in `kind=quotes`:

| minutes into run | lost |
|---|---|
| 8.01 | 935 ms |
| 16.01 | 765 ms |
| 24.03 | 1,292 ms |

**Three rotations, three holes, each at an exact boundary — and the run
reported zero gaps.** The clean soak reported two entries above was clean
because the loop said so.

### And after

A ten-minute run across one rotation, same query:

```text
  minutes into run   largest gap
  ───────────────────────────────
      7.938            458 ms
      7.999            437 ms
      8.007            459 ms   ← the rotation
      8.107            458 ms
```

**The rotation is no longer visible.** 459 ms against a 450 ms noise floor,
where before it was 935 ms against the same floor. The largest gap anywhere in
the run is 561 ms, at 6.51 minutes, which is a quiet market.

### The duplicate I predicted did not happen

Holding two subscribed sockets should mean the replacement receives frames the
old one also delivered, for the length of the overlap. Near the handover:

```text
  990 payloads, 990 distinct bodies, 0 repeats
```

Because `act()` returns `CloseReplaced` on the very next tick, the overlap is a
single loop iteration — the replacement is subscribed and taken over inside a
few milliseconds, and the venue sends it nothing in between. Recorded because
**a predicted cost that does not appear is worth as much as one that does**,
and the prediction would otherwise stand as a reason not to do this.

### What this says about a promise written three times

The claim was in three doc comments and one policy type, each stating it as
settled. None of them was checked against the record, and the record had the
answer the whole time — in a query of eleven lines over data already captured.

## `count_1m` was between 55% and 63% of a minute — 2026-09-21

The last capture area in the legacy review. Legacy's coverage carried
`window_age_micros` — *how long the current counting window has been open* —
beside **one window shared by every pair**. This tree had neither: each pair's
window began at that pair's first message and rolled on its own schedule.

So the name asserted a minute, the value was whatever had arrived since that
pair's window opened, and two counts on one snapshot were over different spans.

### Measured against the record

A snapshot, and what actually arrived in the sixty seconds before it:

| pair | `count_1m` said | arrived in 60 s | |
|---|---|---|---|
| BTC trades | 181 | 328 | 55% |
| BTC quotes | 379 | 616 | 62% |
| BTC candles | 74 | 123 | 60% |
| BTC funding | 37 | 59 | 63% |

**Differing per pair**, so an operator comparing BTC trades against BTC quotes
was comparing 33 seconds against 37 without being told.

### After

One window for all of them, its age stated, and the field named `count`:

```text
  count_window_secs 37

  pair            count   arrived in the stated window
  ───────────────────────────────────────────────────
  BTC trades        157        156
  BTC quotes        422        412
  BTC candles        80         79
  BTC funding        36         36
```

The residual is the window being truncated to whole seconds — the true window
was 37-point-something and the query used 37 flat. **2.4% at thirty-seven
seconds, shrinking as the window fills**, and now written on the field rather
than left to be discovered. A denominator with an unstated error is the thing
the field exists to remove.

### Three fields, one shape of mistake

This is the third field on this surface whose **name asserted more than the
code delivered**:

| field | said | meant |
|---|---|---|
| `subs_held` | the venue is delivering it | it was sent |
| `count_1m` | a minute | 55–63% of one, varying |
| coverage across a handover | continuous | reconnected, and a second lost |

All three were found by asking the record what the surface claimed, which is a
cheaper check than it sounds: each was a query of a dozen lines over data
already captured. **None would have been found by reading the code**, because
in each case the code matched its own comment — and the comment was the thing
that was wrong.

## The latency, and the tail that was not latency — 2026-09-21

Continuing the audit, this time on a claim that has never had a number. The
tree carries `at_micros` and `recv_micros` on every row because *the difference
between them is the number that matters* — and has never stated it.

### The measurement, and its tail

| series | n | p50 | p95 | p99 | max |
|---|---|---|---|---|---|
| quotes | 49,141 | 330 ms | 569 ms | 731 ms | 1,066 ms |
| trades | 31,653 | 350 ms | 736 ms | **10,325 ms** | **197,983 ms** |

A trade arriving **three minutes** after the venue timestamped it is not
latency.

### It is redelivery, and it is scheduled

Hyperliquid sends recent trade history on every `subscribe`, and the session
rotates every eight minutes. So each rotation redelivers trades already
captured:

```text
  minute of run    redelivered
  ─────────────────────────────
        8              163
       16              161
       24              167
```

**491 rows, 1.55% of the dataset, growing with run length.** Anyone summing
volume without grouping on `trade_id` overstates it by that much.

The design was already right: `trade_id` exists *so two receipts of one trade
are one trade*, and on this venue it is **never null** — 0 of 31,653. What was
missing is that redelivery actually happens, on a timer, with a number.

### The real latency

Excluding redelivery and the opening burst, both series agree:

| series | p50 | p95 | p99 | max |
|---|---|---|---|---|
| quotes | 330 ms | 569 ms | 731 ms | 1,066 ms |
| trades | **346 ms** | **628 ms** | **806 ms** | 1,445 ms |

**A third of a second, median, from venue clock to ours**, and under a second
and a half at worst. The 10 s p99 and the 198 s max were artefacts of counting
a redelivery as a late arrival.

### A candle recurring is not a trade redelivered

Candles repeat `(ticker, at_micros, interval)` at **17.7%**, which is not the
same thing: the live channel re-sends the open bar as it fills, and the
historical walk covers the same bars again. Each row is that bar *as it stood*.
A consumer takes the last by `recv_micros` per key. Quotes repeat **0** times
in 49,141 rows.

Three datasets, three different right answers — which is why *deduplicate the
tape* would have been the wrong fix for any of them.

### A correction

Two entries above I checked for duplicates across a handover and reported
**zero**. That check read `kind=quotes` payload bodies only, where there is
indeed no redelivery. It did not cover trades, which is where the redelivery
is. The claim was true of what it examined and narrower than it sounded.

### And one claim that was exactly right

`buffered` says it is *the live size of the window a crash would convert into a
gap*. Tested with a real `kill -9` at a moment when it read **106**:

```text
  696 payloads durable
    0 payloads durable after the last flush
  newest durable receipt   203,015 µs BEFORE the flush instant
```

and on restart, 24 gaps of cause `crash_unflushed` beginning at **exactly
−203,015 µs** relative to that flush — the same microsecond, arrived at
independently. **The gap is dated from the last durable receipt**, as designed,
not from when the loss was noticed. Recorded because after three claims that
overstated, one that holds to the microsecond is worth saying out loud.

## A window roll read as five instruments going quiet — 2026-09-21

The audit's next field, and this one I broke myself in the entry above.

`PairState::Live` was decided by *is the count above zero*, and the count is a
**tumbling** window — it resets. So every pair that had not spoken since the
reset read as stale **because of the reset**.

Sharing one counting window across pairs, which the previous change did so the
counts would be comparable, turned a staggered and invisible version of this
into a synchronised and obvious one. Sampled every second across a roll:

```text
  window=60s  live=24  stale= 0
  window= 1s  live=19  stale= 5    ← the counter reset
  window= 4s  live=20  stale= 4
  window= 7s  live=23  stale= 1
  window= 8s  live=24  stale= 0
```

**Five of twenty-four pairs, for eight seconds, once a minute, every one of
them healthy.**

### The documentation already said what it should mean

> `Stale` says nothing arrived in the counting window; it does not say that is
> wrong. A quiet instrument at four in the morning is stale and healthy.

The failure is in the word *counting*. Staleness is a question about **time
since the last message** — a trailing window, which does not reset — and the
count needs a tumbling one because a count must reset to be a count. Two
questions, two windows, one of them borrowed for the other.

### After

```text
  window=60s  live=24  stale= 0
  window= 1s  live=24  stale= 0
  window= 7s  live=24  stale= 0
```

### What this one adds to the pattern

The three before it were claims that had always been wrong. **This one I
introduced**, in the change immediately before, while fixing a different claim
on the same surface — and it was visible within a minute of looking, by the
same method that found the others.

A fix that makes an existing flaw *more visible* is not a regression, but it is
not finished either. Sharing the window was right; it exposed a second thing
borrowing that window for a question it could not answer.

## The store's own claims: two hold, one was unstated — 2026-09-21

The audit, turned from the status surface onto the record.

### `stream_seq` survives a crash

The Tier 3 fix was verified on **two clean restarts**. Re-checked on the
harder case, across the `kill -9` from the entry above:

```text
  1,819 payloads, 1,819 distinct sequences, 0 collisions
```

### No venue time is invented

Across 117,451 rows, `at_micros` is **never** equal to `recv_micros` and
**never** ahead of it. The minimum venue-to-receipt difference is 239 ms for
quotes and trades and 392 ms for candles — all positive, all plausible. If a
time were being manufactured from our clock, those would be zero.

### And a third that is true, and nobody had said how much

`at_micros` is nullable on purpose — *an event the venue did not timestamp is
not at any venue time, and giving it ours would make a latency of zero out of
an absence of information*. Correct, and the size of it was never written
down:

| dataset | rows | with no venue time |
|---|---|---|
| `marks` | 8,538 | **100.0%** |
| `funding` | 9,546 | **89.4%** |
| `quotes` | 49,141 | 0.0% |
| `trades` | 31,653 | 0.0% |

`marks` and the live half of `funding` come from one channel that carries no
timestamp at all; funding's other 1,008 rows come from the historical walk,
which does.

**The design is right and the consequence is a trap.** `Reader::view` keeps
such a row once its partition is in range — that is tested. But the README
invites a reader to query the parquet directly, and a hand-written
`WHERE at_micros BETWEEN …` drops **every row of `marks`** and says nothing.

So the README now says how to read the store before it says how to build it,
which it never did: the null venue times, and the redelivery from the entry
above. Both are things a consumer meets on their first real query.

### What the audit looks like from here

Six claims examined across the surface and the store. **Four were wrong**, all
four in the direction of claiming more than was true. **Two were right**, and
one of those — `buffered` — right to the microsecond.

The four wrong ones shared a shape: the code matched its own comment, and the
comment was the thing that was wrong. None was findable by reading. Each took
a query of about a dozen lines against data already on disk.

## The broker asymmetry, exercised at last — 2026-09-21

Three claims that no soak had ever run. Every capture in this tree so far has
had no `[broker]` block, so **`sink_dropped` has read 0 in every status file
ever produced** — which is indistinguishable from a counter that does not work.

Tested against `nats-server` 2.14.5, loaded with this tree's own generated
grant table.

### Absent → warn and carry on

```text
  WARN broker at nats://127.0.0.1:4919 did not answer:
       IO error: Connection refused (os error 61)
  still running, 25 segments captured
```

### Refused → exit non-zero, and say what to check

```text
  exit=1
  broker at nats://127.0.0.1:4919 refused identity datawatch-hyperliquid:
    authorization violation.
    The grant table and this process disagree. Check that
    GALATA_BROKER_PASSWORD_DATAWATCH_HYPERLIQUID is set, and that the table
    loaded into the server grants that identity.
```

Not merely non-zero: it names the identity, the variable, and both places the
disagreement can live.

### Events reach the bus, and the decimal discipline is visible on it

```json
{"address":{"Venue":{"venue":"hyperliquid","ticker":"BTC"}},
 "seq":1790001581010278,"at_micros":1790001592151000,
 "event":{"Quote":{"bid_px":"85851.0","ask_px":"85852.0", …}}}
```

`"85851.0"` — a **string**, not a JSON number, on the wire where a consumer's
parser would otherwise turn it into a double. That is `serde-str` doing the one
job it is there for, and this is the first time it has been seen leaving the
process.

### Never blocks, and drops only after the queue

The server killed mid-run, capture left alone:

| | |
|---|---|
| capture | still running |
| archive | 37 → 300 segments, **10,538 rows** written while the broker was dead |
| `buffered` | 4 — the record never noticed |
| `sink_dropped` after 25 s | **0** — the queue absorbing, nothing lost yet |
| `sink_dropped` after 115 s | **2,754** |

**The counter moves only after the declared queue is exhausted**, which is
exactly what the declaration says it is for: 8,192 events at roughly a hundred
a second is about eighty seconds of outage absorbed before a single event is
lost.

And the reporting is edge-triggered, as designed — one line per transition
rather than one per payload:

```text
  WARN  the sink is refusing events; payloads are still recorded
  INFO  the sink is taking events again
```

Those alternate while the broker is down, because the client's own buffer
drains and refills around the queue's limit. Worth knowing before reading a log
and concluding the broker recovered.

## Replay, run rather than reasoned about — 2026-09-21

The last unaudited surface, and the one whose claim is structural:

> Replay is **refused** durability, because replay reads the record back out
> and writing it would grow the thing it is reading.

Enforced by a type. `Replayed` is constructed only by `replay` and consumed
only by `ingest_replayed`; there is no `Origin::Replay` for a caller to set
wrongly, because the field was removed in favour of the route.

**A structural claim is the one most worth running.** The compiler agreeing
that a type is private is not the same as the file count not moving.

Over the soak's real archive:

```text
  3403 segments, 86384 payloads replayed
  151824 events emitted from the replay
  segments before 3403, after 3403         the record did not grow
  after one ordinary append: 3405          the write path works
```

### The control matters more than the result

*Nothing was written* and *writing is broken* are the same number. So the
ordinary path runs against the same archive object and must move what the
replay did not — otherwise the test proves only that something is broken.

### Writing the control found the guard holding

`Archive::append` is **private**, and the example was refused at compile time.
`check-ingest-callers.sh` exists to say *no caller reaches past the one path to
the record*, and here the language said it first. A guard that the language
also enforces is a guard that cannot be evaded by someone who does not know it
is there.

### And the control exercised the failure path by accident

The control payload was chosen to be unparseable, which produced two segments
rather than one:

```text
  kind=trades/date=1970-01-01/t-1_1_10718_1.parquet            the payload
  kind=trades/date=1970-01-01/failures/t-1_1_10718_2.parquet   the failure
```

| row | seq | channel | bytes | error |
|---|---|---|---|---|
| payload | 0 | control | 2 | — |
| failure | 0 | control | — | `unrecognised channel "control"` |

**The payload is archived although it would not parse** — filtering the record
by parse success would discard exactly the evidence a normalisation defect is
diagnosed from. The failure row **joins it on `seq`**, lives in a `failures/`
sibling, and carries **no payload column**. Three claims from Tier 1, none of
them the one being tested, all holding.

### The audit, closed

Fourteen claims examined across the status surface, the store, the broker and
replay.

| | |
|---|---|
| wrong | **4** — all four claiming more than was true |
| right | **10** — one of them to the microsecond |

Every one of the four was a case where **the code matched its own comment and
the comment was wrong**, so none was findable by reading. Each took about a
dozen lines of query against data already on disk — and three of the four were
found by asking a single question: *does the record agree with what the
surface says about it?*

## A rustdoc warning that hid for six changes — 2026-09-21

`cargo doc` had been reporting one warning since `doc_cfg` was turned on, and
it stayed through six changes because **rustdoc reports a redundant explicit
link without a file or a line**:

```text
  warning: redundant explicit link target
    = note: when a link's destination is not specified,
            the label is used to resolve intra-doc links
```

Two earlier attempts to find it went wrong in instructive ways. Stripping every
self-resolving-looking link at once produced **nine** warnings instead of one,
because most of those targets were genuinely needed. Fixing the two most likely
candidates individually turned each into an *unresolved* link — worse than the
warning being fixed.

Bisecting one at a time settled it in six builds: every candidate but one
gained an unresolved link when stripped, and the remaining one went to zero.

**Guessing cost more than bisecting would have**, twice, on a search space of
eight.

### And it is now held by the build

`check-docs.sh` runs `cargo doc` with `-D warnings`, the same bargain the rest
of the workspace makes. A broken intra-doc link is invisible locally and
permanent once published — the page shows ``[`Thing`]`` as literal text and
nobody who sees it can do anything about it.

Stable rather than nightly: `--cfg docsrs` only adds the feature badges, link
resolution is the same either way, and a guard needing a nightly toolchain is a
guard most machines skip.

Zero warnings across the workspace, and the guard was watched going red on a
link to something that does not exist.

## The handover fix, across three rotations — 2026-09-21

The defect was measured over **three** rotations and the fix validated on
**one**. That asymmetry is not a detail: a single clean handover is also what a
quiet minute looks like.

A 26-minute run, three handovers, zero warnings, 3,088 segments. The handovers
landed at 8.00, 16.00 and 24.01 minutes — and the largest gap within three
seconds of each:

| handover | before the fix | after |
|---|---|---|
| 1 — 8.00 min | 935 ms | **521 ms** |
| 2 — 16.00 min | 765 ms | **469 ms** |
| 3 — 24.01 min | 1,292 ms | **635 ms** |

### Against what?

The run's own gap distribution, over 60,923 intervals:

```text
  median      0 ms      quotes arrive in bursts
  p99       242 ms
  p99.9     545 ms
  max     1,762 ms      at 7.64 minutes — a quiet market, not a handover
```

**All three handover gaps sit at p99.9.** Two below it, one just above. Before
the fix they were 1.7×, 1.4× and 2.4× that figure, and each was the largest gap
in its neighbourhood by a clear margin.

The handover is no longer distinguishable from the market being quiet, which is
the strongest form the claim can take: not *smaller*, but *not findable*.

### Why bother, having already tested one

Because one measurement of a periodic effect cannot tell a fix from a lucky
sample, and the original defect was periodic. The comparison only means
anything because both sides used the same query over the same shape of run —
which is also why the before-figures were worth keeping rather than
summarising.

## What a publish would ship, and in what order — 2026-09-21

Publishing is postponed, which makes this the right moment: everything below
is checkable **before** the irreversible step, and useless after it.

### Two crates can be verified today, two cannot

```text
  galata-wire        no internal dependencies    packages and builds
  galata-segments    no internal dependencies    packages
  galata-broker      needs wire                  cannot package yet
  galata-datawatch   needs wire, segments, broker    cannot package yet
```

```text
  error: failed to prepare local package for uploading
  Caused by: no matching package named `galata-wire` found
```

**Correct, not a defect.** `cargo package` resolves dependencies from the
registry, and two of these are not on it. What it means is that **the publish
order is forced**, and getting it wrong fails partway through a sequence that
cannot be undone. That order was nowhere written down; it is now in the README.

### `--list` checks what `package` cannot

`cargo package --list` does not resolve dependencies, so it works for all four
— which makes *what would ship* holdable even for the crates that cannot yet be
built from a tarball.

`check-package.sh` holds three rules, each watched failing:

| rule | why |
|---|---|
| every crate declares `include` | without it cargo ships the directory minus gitignores — and **this tree's default archive root is `var/`**, which holds captured market data |
| the tarball carries its licence, README and source | `include` is a **whitelist**: a typo drops a file silently and the crate still publishes, just without its licence |
| nothing from `var/`, `target/` or a dotfile | the deny side, checked against the real file list rather than the whitelist's intent |

All four pass today. The first rule is the one with teeth: a crate that lost
its `include` line would publish somebody's order flow, permanently, and
nothing else in the tree would notice.

### And the plant is the point

The guard's plant removes `"/LICENSE-MIT"` from one `include` list. The crate
still builds. It still passes every other check. It still publishes — without
the licence it claims in its own manifest.

That is the shape of every publish defect worth guarding: **not something that
breaks, something that succeeds while being wrong.**

## Answered by reading, not by running

Recorded because a design question resolved from documentation is still not a
measurement, and the distinction matters when the answer turns out to be wrong.

| question | answer | source |
|---|---|---|
| does `bbo` carry sizes? | **yes** — it is functionally `l2Book` with `nLevels: 1, strict: true` | the venue's own subscription documentation |
| how often does `bbo` fire? | ~~bounded by block cadence and by change~~ — **24 msg/s over three coins, 4.0× the bytes of `l2Book`** | *superseded by measurement, 2026-09-21* |
| does `activeAssetCtx` cover the HIP-3 `xyz` dex? | ~~unresolved~~ **yes** — all three `xyz` instruments carry funding and marks | *answered by a soak, 2026-09-21* |

**Both of the deferred ones are now measured, and one of them was wrong.**

*How often `bbo` fires* was read from documentation as **bounded**, which reads
as an argument that it is cheap. Measured, it is 4.0× the bytes of the
`l2Book` it replaced. The reading was not false — it does fire only on change
— but the inference drawn from it was, and that is the failure mode this
section exists to catch.

*Whether `activeAssetCtx` covers the HIP-3 dex* is the one that would have
cost something: if it were main-dex only, CL, XYZ100 and GOLD would carry no
funding and no mark, and the declaration would have to say so rather than the
walk discovering it. A 24-minute soak settles it from the record rather than
from a probe:

```
  ticker    funding rows   distinct rates
  ──────────────────────────────────────
  BTC             1,591              332
  ETH             1,591              348
  HYPE            1,591               39
  CL              1,591              426   ← xyz
  XYZ100          1,591              292   ← xyz
  GOLD            1,591               91   ← xyz
```

Identical row counts and genuinely varying rates on all six. Not zeros, not
repeats — the HIP-3 instruments are served exactly as the main-dex ones are.

## The soak itself, 24 minutes and 24 subscriptions — 2026-09-21

Reported because *nothing went wrong* is a measurement too, and this tree has
recorded plenty of the other kind.

```
  24/24 subscriptions live      0 refused
  2,853 segments, 19 MB          0 warnings
  74,418 payloads → 135,535 rows 0 unparsed
  0 gaps                         0 dropped to the sink
  galata-watch: nothing to report (8 partitions)
```

The same soak livelocked the *chain* cursor within twenty-five minutes, which
is recorded above. **One venue clean and the other stuck, in one run**, is the
argument for soaking both at once rather than each alone.

## Was open, waiting on a soak — all three now measured

The soak happened. Each of these had carried a *not measured yet* note since
Tier 0 or Tier 1, and **two of the three refuted the reasoning they replaced**
— which is the argument for taking the figure rather than acting on the worry.

- ~~**What does `catch_unwind` cost on the one path?**~~ **Measured: under
  20 ns per call**, and the end-to-end instrument cannot resolve it — its
  variance is ±35%, orders of magnitude larger. The Servo figure is superseded
  by the inlining of the try closure into the happy path. The batching
  mitigation is **not** taken: it would delay the anomaly a failed parse
  publishes, for an effect nothing here can detect.

- ~~**A byte bound on row groups.**~~ **Measured**: 16,384 rows is 567 KiB of
  transfers and 601 KiB of mints, so a bound would change nothing for either.
  Still unset, and what would turn it is now named — a **wide** dataset, since
  the row count was measured on `quotes` and a `book` row is many times a
  transfer's width.
- ~~**Compression per store.**~~ **Measured, and it refuted the reasoning it
  replaced**: lz4 is 2.3× larger than zstd on the record for a 5% read saving,
  and on the tape the *windowed* read — the one that matters — is flat across
  every codec, because pruning bounds how much is ever decompressed. `Zstd` on
  both, now for a reason.

## Projecting the trailing window — 2026-09-24

*Behind `TRAILING_DAYS = 3` in `py/flows/project.py`, and behind scheduling the
projection after the compaction rather than beside it.* Measured with the
release binaries, invoked through the lane's own runner (so with the scrubbed
environment a scheduled job gets), on a copy of the 4-hour soak's archive:
263 MB, 64,587 segments, 1,352,340 payloads, dates 2026-09-20 and 2026-09-21.

```
  galata-tape-rebuild --replace hyperliquid 2026-09-19 2026-09-22
    uncompacted archive, first run      16.00 s   1,815,628 rows · 21 segments
    uncompacted archive, again           9.34 s   21 partitions replaced
  galata-compact                         9.44 s   64,587 → 13 segments
  the same rebuild, compacted archive    4.70 s
```

**The three runs wrote identical segment names and identical bytes** —
sha256 over all 21 files, compared before and after a second run, and after a
compaction in between. So the window is safe to replace every night, and a
compaction between two projections changes nothing a reader can see.

Two decisions rest on this:

- **Three days is cheap.** The soak holds roughly a sixth of a day at six
  instruments; a full day's window at the compacted rate is on the order of a
  minute, nightly. The window could be wider for a cost this small. It is not,
  because two missed nights self-healing is the property wanted, and a wider
  window is more partitions emptied by `--replace` while it runs.
- **Compaction first is 3.4× cheaper**, not merely tidier: 4.70 s against
  16.00 s for the same rows, because the rebuild pays per segment opened. That
  is the measured half of why the projection is at 00:40 behind the 00:10
  compaction, with the `galata-record` resource to order them when a
  compaction overruns.

The day-scale figure is an extrapolation from a sixth of a day, stated as one.
It is re-measured when a second venue is declared, since the window is
projected once per venue.

The same session ran every scheduled flow once against a copy of `var/`:
`compact-the-archive` 4,780 → 13 segments in 1.68 s; `project-the-closed-days`
2,313 payloads → 15,391 rows in 0.61 s, then identical on the second run;
`report-what-retention-would-expire` *nothing to do* (no `[retention]`
block); `judge-the-record` *nothing to report* over 13 partitions. The first
of those runs is also where `NO_COLOR` came from: tracing-subscriber coloured
every line, and the run results were escape codes.

## `--replace` took every venue's tape, and the holds that did not exist — 2026-09-24

**Found by reading, reproduced before it was fixed.** The tape partitions by
`kind=/date=` and carries `venue` as a column (Tier 3, above), and
`--replace` removed each partition it would write with `remove_dir_all`. So
replacing one venue's day removed **every** venue's rows of that kind and
day. `another_venues_rows_survive_replacement` was written first and failed
on the unchanged code: *"another venue's segment did not survive a
replacement of hyperliquid."* Latent only because one venue is declared. The
nightly projection rebuilds each declared venue in turn, so the day a second
venue joined `quotes`, the second projected would have erased the first's,
every night, with the gate green.

**Fixed at segment granularity, by the footer.** `venue` is already a
`PRUNE_ON` column, so every tape segment's footer states its venue bounds.
Replacement now removes a segment only when `min = max = a venue this run
rebuilds`, refuses a mixed or statistics-less segment by name, and plans every
removal before making any. Checked against the real tape: all 14 segments in
`var/tape` carry exact bounds (`hyperliquid` .. `hyperliquid`), so nothing
existing refuses. **DuckDB 1.5.5's `parquet_metadata` reports `stats_min` and
`stats_max` as NULL for every one of them.** Those are the deprecated footer
fields; the bounds are in `stats_min_value`/`stats_max_value`. Asking the
wrong column says a healthy tape has no statistics.

Across processes, with the release binary, on a copy of the record: a
`rh-crypto` quotes segment planted beside `hyperliquid`'s (39,231 rows beside
40,611, written by DuckDB with exact statistics) was **byte-identical** after
`galata-tape-rebuild --replace hyperliquid` (sha256 `825d3ceed6cfba8d…` before
and after), and both venues' counts were unchanged.

**Holds.** `galata-segments` gained a shared mode on the same `.compact.lock`.
The rebuild holds the archive shared and the tape exclusive, and waits up to
ten minutes. Deletion holds both exclusively and refuses. Observed with a
second process holding the archive exclusively for 3 s: the rebuild logged
that it was waiting and finished after 3.95 s. Deletion and compaction then
each refused by name in **40 of 40** trials.

**And three trials that did not.** The first three cross-process checks, run
by hand, had `galata-compact` and `galata-retain --delete` take their
exclusive hold beside a Python process's `flock(LOCK_EX)` on the same path.
In the same minutes the rebuild's shared hold *was* refused by that holder,
which rules out a wrong path. Nothing was rebuilt in between. Every one of the
46 trials after them refused correctly, including three on a fresh copy with
the holder's and the path's inode compared and equal. **Unexplained.**
*(Explained 2026-09-26: the tools began running only after the holder's fixed
sleep had ended, delayed by macOS's launch-time assessment. See "The three lock
trials, explained" below.)* It is recorded rather than dropped, and the claim is now checked on every gate run
by `tests/holds.rs`, where the test binary re-runs itself as the other
holder. The unit tests had only ever taken both holds inside one process,
which proves the modes and not the claim.

**The same session found why this machine's test runs stall.** A freshly
linked test binary sat in `_dyld_start` for over five minutes, as `sample`
showed, before running a line; the same binary run again started in about
20 s and passed in 0.02 s. That is launch-time assessment of a new executable
on macOS, not the tests. It is the likeliest reason `tests, offline` has
varied between 44 s and 233 s in the gate's own timing.

## A stream sequence is per venue, and the tape compared it across venues — 2026-09-24

**The root cause of the previous section, found one layer down.** Each capture
process numbers its archive from its own boot time in microseconds
(`Capture::new`: `from_seq(now)`), one process per venue. Tier 3 removed the
tape's `venue=` level, so every venue that supplies a dataset writes into one
`kind=/date=` partition. Three things compared sequences there: replacement
(fixed last section, by statistics), the layout check, and the bounded
reader. Both remaining defects were reproduced on the unchanged code:

```
  check_layout, venue-a 100..200 beside venue-b 150..250
    → OverlappingRanges { s-100_200, s-150_250 }      a problem that is not one

  venue-a quotes at 5,000,000; venue-b quotes at 100, funding at 150
  Reader::open(["kind=quotes", "kind=funding"])
    → Bound { position: 150 }, quotes seen [100]      venue-a's durable row gone
```

The second is the worse: no error, and a view that silently omits a venue's
durable rows because another venue's process booted later.

**Statistics were the wrong evidence, and the tower had already said so.**
Its `Instrument::last_micros` doc: *statistics in this tree may answer only
no.* arrow-rs has shipped wrong string min/max (apache/arrow-rs #641, #6867)
and a statistics bug in arrow 60, the version pinned here (#11073). The
previous section used `min = max = v` as a *yes* to delete a segment. Now
every tape segment holds one venue by construction (the writer groups by
venue) and states it as key-value footer metadata, `galata.venue`: stated by
the writer, read back byte for byte, at footer cost. Replacement, the layout
check and the bound all read the label, and `string_bounds` is gone.

**The bound is now a position per venue.** Measured with the tower's
`cost-of-a-bound` against the rebuilt real tape (2 `quotes` segments):

```
  open + bound, before (names only)        53 µs
  open + bound, now (one label per segment) 124 µs
  a full view of the same kind              3.0 ms
```

Still 24× cheaper than reading, which is the ratio the tower's watch rests on.
**But it is no longer flat**: a footer is opened per segment, about 35 µs each
here, so the cost grows with retained history. That is affordable today, and
the remedy is known without being built: a segment is immutable after its
rename, so a label can be cached by path. It is measured again when history
makes it matter, not guessed at now.

`var/tape` was rebuilt: 14 segments, every one labelled `hyperliquid`,
`check_layout` clean.

**And one guard defect on the way.** galata-tower's `check-against-tarballs.sh`
packaged this workspace without the purge `check-tarball-builds.sh` has always
done. Cargo treats a registry-sourced crate as immutable, so verifying
galata-datawatch reused a galata-segments 0.1.0 compiled from the previous
section's source, and failed on `label`, which the current source has. The purge
is now a verb of this guard, and the tower calls it rather than copying it.

## What the per-venue bound costs, and the cache that pays for it once — 2026-09-24

The previous section extrapolated that labelling made the bound linear in
segments. `examples/cost-of-labels.rs` measures it, on tapes of one-segment
commits alternating two venues:

```
  segments   Bound::of, cold   Bound::of_cached, warm
        10          809 µs              249 µs
       100          3.3 ms              354 µs
     1,000         25.7 ms              3.3 ms
```

About 20 µs a segment cold. galata-tower computes a bound for each of six
kinds every second, so at 1,000 segments a kind the cold figure is ~150 ms of
every second spent asking whether anything moved, growing with a tape
retention keeps forever. `LabelCache` — path to (size, mtime, label), the key
DataFusion's parquet metadata cache uses — reads each footer once per
process; the tower's watch holds one for its lifetime.

**Warm is still linear**, at about 3 µs a segment: the directory listing and
one `stat` per segment to prove it unchanged. That is ~20 ms a second at
1,000 segments a kind — 7.7× less, not free. Removing the `stat` would mean
trusting a path not to be reused, which `--replace` does on purpose; the
`stat` is what makes a replaced segment be read again.

## How long healthy capture is silent — 2026-09-25

*Behind the deployment's `[watch] max_record_age_secs = 300`.* Silence here
is the interval between one archive segment's last receipt and the next
segment's first, across every kind, read from segment names alone:

```
                         intervals   p50    p99    p99.9   worst
  4-hour soak               16,720   0.4 s  1.5 s   1.9 s   2.9 s
  var/archive (w/ today)     3,501   0.5 s  1.8 s   7.7 s  52.0 s
```

The 52 s is a planned restart and a connection handover. 300 s is about six
times the worst silence healthy capture has produced and a hundred times the
soak's — far enough that a finding means capture stopped, near enough that
it is found at the next hourly watch.

## `--replace` took other receipt days' rows, and every boot's walk made it happen — 2026-09-25

**Found by reasoning, then run before anything was changed**, on a copy of the
real `var/archive` and `var/tape` with the release binary. The tape partitions
by the **venue's** time; the rebuild reads the archive by **receipt** day. A
boot's walk receives old history today — the 09-25 boot walked candles and
funding back to 09-22 06:30, and the 09-22 boot had walked back to 09-20 — so
one `kind=/date=` partition is fed by several receipt days. `--replace`
removed every segment of the venue in each partition it wrote.

```
  tonight's projection    --replace hyperliquid 2026-09-23 2026-09-26   "3 segments replaced"
    candles/date=2026-09-22   2,518 rows (received 09-22) → 6,306 (received 09-25 only)
    funding/date=2026-09-22     415                      →   102
    gaps/date=2026-09-22         72                      →    24

  the obvious repair      --replace hyperliquid 2026-09-22              "11 segments replaced"
    date=2026-09-22           the 09-22 rows back, the walked rows gone
    candles/date=2026-09-20   7,883 →   774
    funding/date=2026-09-20  13,394 →    12
```

**No order of per-day replacements converged**: each removed what the other
wrote, and only one run over every receipt day produced the right tape. The
worst casualty is `gaps` — a tape short of gap rows reads as covered where it
is not. `quotes`, `trades` and `marks` were untouched only because the venue
serves no history for them, so no walk reaches back into their dates.

**Fixed by the unit the rebuild reads** (`replace-by-source`). A tape segment
now holds one venue's rows from one **receipt** day and states that day in its
footer (`galata.source_day`), and replacement removes a segment only when its
venue is rebuilt *and* its source day is in the run's range — anywhere in the
tape, never by the partition it sits in. Replacement by sequence range was
considered and does not work alone: the nightly window slides a day, so last
night's segment spans days tonight's run half-reads, and neither removing nor
keeping it is right until segments are cut at receipt days — at which point
the day is the simpler key.

`a_walked_day_does_not_cost_the_live_day_its_rows` and
`rebuilding_the_live_day_leaves_the_walked_rows` were written first and failed
on the unchanged code with exactly the loss above.
`any_order_of_day_rebuilds_converges_on_the_full_rebuild` holds the property
the defect broke: every order of three walked receipt days, from an empty tape
and from a full one, ends byte-identical to a single full rebuild.

**Proved on a fresh copy of the real record**, with the rebuilt release binary:

- **The old tape refuses.** `--replace hyperliquid 2026-09-23 2026-09-26` over
  the 14 pre-change segments exited 1, naming
  `kind=candles/date=2026-09-20/s-21_1790058447399152.parquet` and the remedy,
  and `diff -r` found the tape unchanged.
- **One full rebuild, then tonight's projection, is the full rebuild.** The
  tape removed and rebuilt `2026-09-20 → 2026-09-26` (696,797 payloads →
  926,139 rows in 29 segments, 5.63 s). Then the nightly run `[09-23, 09-26)`
  with `--replace` (13 segments replaced, 4.43 s): `diff -r` against the full
  rebuild, **identical**. Then the reverse repair, `--replace 2026-09-22`
  (11 replaced): **identical** again.
- **Nothing lost against the pre-change tape**: 0 of 24 `(kind, date)`
  partitions hold fewer rows. The two the defect had emptied hold both receipt
  days: `candles/date=2026-09-22` 2,518 → 8,824 (= 2,518 + 6,306 walked),
  `funding` 415 → 517, `gaps` 72 → 96.
- **What the split costs: 5 segments.** 29 segments over 24 partitions, and
  the extra five are exactly the partitions a walk reached into
  (`candles` and `funding` on 09-20 and 09-22, `gaps` on 09-22), one extra
  receipt day each. The removal plan reads two labels per segment; at the
  ~20 µs a label measured in `examples/cost-of-labels.rs` that is about 1 ms
  over this tape, inside a 4.43 s run.

## What Hyperliquid says about an account, read before the ledger — 2026-09-25

*Mainnet `info` endpoint, unauthenticated. Addresses taken from the public
`recentTrades` feed of `xyz:GOLD` (9 addresses), plus 4 sub-accounts one of
them listed. None of these accounts is ours, and no address is recorded here:
the figures are the shapes and modes, which is what the ledger's design needs
(`openspec/changes/ledger-accounts-and-snapshots`).*

**Each HIP-3 dex keeps its own margin.** `clearinghouseState` with
`"dex": "xyz"` answers with its own `marginSummary`, `crossMarginSummary`,
`withdrawable` and `crossMaintenanceMarginUsed`, and the main-dex answer
(`dex` absent) holds none of the `xyz:` positions. On 4 of 4 accounts the two
answers had different `accountValue`s. For example, one account held `0.0` on
the main dex and `238.85` on `xyz` with six `xyz:` positions. The ledger
snapshots per (account, dex) (D6), and a coin on `xyz` comes back as
`xyz:GOLD`, prefixed, as the market-data wire already handles.

A position carries `coin`, `szi` (signed size), `entryPx`, `positionValue`,
`unrealizedPnl`, `returnOnEquity`, `liquidationPx`, `leverage`, `maxLeverage`,
`marginUsed` and `cumFunding`. **No mark price**, as legacy read on 2026-08-24.

**`subAccounts` answers `null`, not `[]`, when there are none** (4 of 9). A
master with sub-accounts gets a list (1, 5, 1, 1 and 4 entries), each
`{master, name, subAccountUser, clearinghouseState, spotState}`. The
sub-account's address is `subAccountUser`. The embedded `clearinghouseState`
is the main dex's. **Discovery's archived bytes therefore include spot
balances**, although the ledger reads none of them.

**`userRole` says whether an address is a sub-account**: `{"role": "user"}`
for 7 of 9, and `{"role": "subAccount", "data": …}` for 2. A sub-account's
address declared as a master is detectable. The call weighs 60.

**`userAbstraction` states the account's mode as a bare string, and there are
four**, over the 13 addresses:

| mode | accounts | acct `accountValue` while flat | spot USDC beside it |
|---|---:|---|---|
| `unifiedAccount` | 6 | `0.0` on all 4 flat ones | 581.78, 317.11, 1,440.37, 0 |
| `portfolioMargin` | 3 | `0.0` on the flat one | open: 1,884.75 perp beside **693,340.01** spot |
| `disabled` | 3 | `0.0` | 0 to 4,698.53 |
| `default` | 1 | `0.0` | none |

Legacy's testnet finding reproduces on mainnet: a flat unified account reads
`accountValue 0.0` beside real cash in spot. **Portfolio margin has the same
shape**: its collateral is spot too. So *equity not held* (D9) covers
`unifiedAccount` and `portfolioMargin`. For `disabled` and `default` the
perp figures are the account's own. A mode the ledger does not recognise is
recorded as unknown. `userAbstraction` is not in the documentation, so it is
treated as undocumented and read once per account at boot and with each
discovery run.

**The budget, read from the documentation today**
([rate limits](https://hyperliquid.gitbook.io/hyperliquid-docs/for-developers/api/rate-limits-and-user-limits)):
*"The following rate limits apply per IP address: REST requests share an
aggregated weight limit of 1200 per minute."* `clearinghouseState` and
`spotClearinghouseState` weigh **2**, `userRole` **60**, and *"all other
documented `info` requests"* **20**, which covers `subAccounts`. `userFills`,
`userFillsByTime` and `userFunding` add weight per 20 items returned, which
matters for Tier 13's walk. These are the figures D8 uses, replacing legacy's
2026-09-06 readings (unchanged except `userRole`, which legacy did not list).

## Projecting hourly, today included — 2026-09-25

*Behind `project-every-hour`.* Once `replace-by-source` made a replacing run
remove only its own receipt days, the projection could run hourly over
`[today − 3, tomorrow)`. The cost question is today: compaction only folds
closed days, and the rebuild pays per segment opened (3.4× above).

Measured at 12:02 UTC against the real archive, read-only, into a scratch
tape, with the release binary:

```
  today's archive      ~11,600 segments per kind (candles 11,574 · quotes 11,677 · trades 11,629)
  today alone          959,070 payloads → 1,261,848 rows in 13 segments     8.63 s
  the hourly window    [09-22, 09-26) --replace, 961,725 payloads, 13 replaced   7.72 s
```

Half a day in, the whole window is under 8 s. **A full day is estimated at
roughly double, about 17 s at 23:40**. That's an extrapolation from half a day,
stated as one, and re-measured from the flow's own run times once it has run
past 23:00. That puts an hour's run at seconds, under 7 minutes of CPU a
day, and the rows of the replaced days absent from the tape for about as long
each run.

## The ledger's first live run, against the zero address — 2026-09-25

*The release `galata-ledger hyperliquid`, mainnet, for 35 s at
`snapshot_secs = 10`, into a scratch root. The master was
`0x000…000`: an address nobody holds, which the venue answers for all the
same (557.14 on the main dex, 1,002.5 on `xyz`). A test of the mechanics on
real bytes, not of an account; task 7.1, an hour on a real master, is still
to run.*

- **Eleven segments, each one accounted for**: the role answer, the
  sub-account listing (`null`, recorded as a run that answered and found
  none), the mode answer (`"default"`), and four passes of two snapshots —
  one per dex. No miss, no gap.
- **Every segment carried the alias and the same fingerprint** in its footer,
  and every snapshot payload held its dex and the mode answer it was
  stamped with beside the venue's state, byte for byte. Read back with
  pyarrow, not with this crate.
- **No address reached a name**: the paths were `venue=hyperliquid/
  account=acct/kind=…`, and the status file (`ledger-hyperliquid.json`)
  carried aliases, times and counts.
- **The root was created 0700**, and a root made 0755 was refused before
  anything was asked.
- **SIGTERM stopped it cleanly**, as capture's does.
- **Repointing the alias was refused live**: the same root, the same key, a
  different address — refused naming both fingerprints and the newest
  segment, and nothing was written (11 segments before, 11 after).

## The ledger's outage test — 2026-09-25

*Task 7.2. A scratch ledger (its own root and status, the zero address, a
10 s cadence) reached the venue only through a local CONNECT proxy, and the
proxy was killed for 30 s mid-run and started again. The outage reached that
process alone: capture uses the same host and was never cut (`pid 49621`
before and after), and the installed ledger ran beside it with no miss and no
gap. A staged outage was never written into the real `var/ledger`.*

```
  −23.8 s … −2.6 s   three passes, two snapshots each (main, xyz)
     0.0 s           proxy killed
   +7.5 s            2 gaps  margin · poll_failed · from −3.0 / −2.8 s · 10.5 s wide
  +17.6 s            2 gaps  same start · 20.6 s wide
  +27.6 s            2 gaps  same start · 30.6 s wide
  +30.0 s            proxy restored
  +38.0 s … +48.8 s  snapshots again, both dexes; no gap after recovery
```

- **Held:** every missed cadence recorded a gap for each dex, dated from the
  last answer actually recorded, never from the moment the loss was noticed.
  The first snapshot after recovery came on the next cadence.
- **Consecutive misses nest, and grow.** Each gap runs from the last answer
  to *now*, so three misses give 10, 20 and 30 s gaps over one 30 s loss.
  This is the shared poll lane (`venue::Cadence`) as `poll-source` specifies
  it, and capture's polled venues behave the same way. **A reader must take
  the union of a series' gaps, never the sum**: summed, this outage reads as
  60 s per dex. The ledger spec's *"one cadence wide"* was wrong for any but
  the first miss.
- **A gap does not say which dex it is about.** `Gap` carries the account
  (in its address), the series and the interval, and the ledger snapshots
  per (account, dex): the two gaps of each pass above are the main dex's and
  `xyz`'s, and nothing in the record tells them apart. **Fixed the same
  day**: `Gap` carries an optional `dex`, spelled as the margin rows spell
  it (`None` is the main dex), and a market-data gap and every older row
  read as before (`a_gap_names_its_dex`).

## The ledger's first hour on the real master — 2026-09-25

*Task 7.1. `com.galata.ledger.hyperliquid`, installed from the main checkout,
on the operator's master account (alias `acct`, main dex and `xyz`,
`snapshot_secs = 300`, `discover_secs = 600`), 14:39:38–15:39:38 UTC. The
hour spanned three starts: the install, a SIGTERM through launchd, and a
restart onto the build that names a gap's dex (15:05:10).*

| | the hour |
|---|---|
| accounts | `acct`; a master (`userRole`), no sub-accounts |
| mode | `unifiedAccount`, flat: `0.0` on both dexes, so every margin row says equity not held |
| snapshots | 13 on the main dex, 13 on `xyz`: twelve on the cadence, and one more at each start |
| answers archived | 26 `clearinghouseState`, 8 `subAccounts`, 8 `userAbstraction`, 3 `userRole` |
| segments, bytes | 45 segments, 69,442 bytes |
| weight spent | 552, 9.2 a minute, against the declared 300 (`ledger_share = 0.25`) |
| misses, gaps | 0, 0 |

- **The restarts cost more than the cadence does.** The steady state is 576
  snapshots and 288 discovery answers a day, **864 segments** and 4.8 weight
  a minute. This hour ran above it: each start asks the role (60), runs
  discovery and snapshots at once, and three starts in one hour are not a
  steady state.
- **Every start passed the fingerprint check** against the history the one
  before had written, and every stop was clean.
- **Capture restarted on its own during the hour** (14:50, a deploy of the
  candle-width change) with the `[ledger]` block in its configuration, and
  started: the refusal `2154fbd` fixed would have kept it down.
- No gap was recorded, so the dex a gap names is proven by the outage test
  above rather than here.

## What Hyperliquid holds of an account's history — 2026-09-25

*Before `ledger-events` (Tier 13). Mainnet `info`, unauthenticated, on the
public addresses sampled earlier the same day and the operator's master
(read through the ledger's own vault token, printed nowhere). Figures are
shapes, counts and dates; no address is recorded.*

**Fills (`userFillsByTime`)** page 2,000 at a time, oldest first, forward
by `startTime`, and one call carries **every dex** (`xyz:` coins prefixed).
A fill is `closedPnl, coin, crossed, dir, fee, feeToken, builderFee, hash,
oid, px, side, startPosition, sz, tid, time`, plus **`twapId`**, which the
documentation does not list.

- **`tid` alone is not a fill's identity.** In one account's 25,655 fills,
  220 trade ids sat on more than one order id. `(tid, oid)` is.
- **The documented reach is not the reach.** The documentation says *"only
  the 10000 most recent fills are available"*. One account returned 25,655
  distinct fills back to 2023-08-16, ending on a short page; another
  returned 17,720 in the four hours since 12:19 today. **But a reach
  exists**: that second account's first deposit and first funding payment
  are from 2024-09-27, and it holds no fill before 12:19 today — a day
  asked for five days back returned none. So fills can be lost to the
  venue, by a rule that is not a count this ledger can apply.
- **The loss is detectable, not predictable.** A funding payment on an open
  position at T proves a fill at or before T. Fills that begin after the
  account's first funding payment are fills the venue no longer holds.

**Funding (`userFunding`)** is `{time, hash, delta: {type, coin, usdc, szi,
fundingRate, nSamples}}`, 500 a page, oldest first, forward by
`startTime`, every dex in one call. Asking again from a page's last time
repeated 10 rows — several coins settle in one hour — so the overlap is
inclusive and `(time, coin)` is the identity. **Sign, on mainnet**: `usdc`
is negative exactly when the position pays (long with a positive rate,
short with a negative one), as legacy read on testnet. Funding reached
each sampled account's first day.

**Ledger updates (`userNonFundingLedgerUpdates`)** are `{time, hash,
delta: {type, …}}`, at most 2,000 an answer. Seventeen types over thirteen
addresses: `send` (with `sourceDex` / `destinationDex`, so it can move
margin **between dexes**), `deposit`, `spotTransfer`,
`accountClassTransfer` (`toPerp`), `withdraw`, `spotGenesis`,
`internalTransfer`, `rewardsClaim`, `vaultDeposit`, `cStakingTransfer`,
`subAccountTransfer`, `vaultWithdraw`, `borrowLend`, `liquidation`,
`vaultCreate`, `vaultDistribution`, `activateDexAbstraction`. The
counterparty sits in fields named `user`, `destination` or `vault`,
depending on the type.

**The operator's master**: no fills, no funding payments, one ledger update
(a `send`, 2026-08-23). Its history is whole.

**No weight is reported in an answer's headers**; the documented weights
(20, plus 1 per 20 items for fills and funding) are the only figures.

## What a fold can check a fill against — 2026-09-25

*Before `ledger-fold` (Tier 14). 2,000 real fills of one public account
(`userFillsByTime`, one page) and 61 open positions across four public
accounts (`clearinghouseState`). Counts and figures only.*

- **`startPosition` chains.** Per coin, each fill's stated position before
  it equalled the previous fill's position after it: **1,987 checks, no
  break.** A fold can open a book at the first fill it holds, and a lost
  fill shows as the first break after it.
- **`closedPnl` is not what the documentation says.** The documentation
  gives *"only the fee for an opening trade"* and a fee term on closing
  ones. On all 1,221 opening fills `closedPnl` was **0**. On closing fills
  it matched a weighted-average fold **excluding** fees: exactly on 321 of
  779, and within rounding on the rest.
- **The rounding is relative.** The venue keeps an entry price to about six
  significant digits (4 to 8 on the 61 positions; 29 had exactly 6). The
  largest difference from the exact fold was 0.027166 on a 19,883.68
  notional, and every one was within **1.31×10⁻⁵ of notional**; an
  absolute 0.01 would have called 13 of them skew. So the fold's realised
  check takes a tolerance relative to notional, suggested 2×10⁻⁵.

## Statistics derived from the real tape, beside the ones the design typed — 2026-09-25

*`galata-derive hyperliquid 30m --from 2026-09-20T21:14 --to
2026-09-22T06:30 --min-observations 20 --z 2 --reference BTC`, on the real
`var/tape`: the window and horizon of the tower's Portfolio design, whose
figures were typed into it with a caption, "read ρ as indicative".*

**The first rule dropped everything.** It dropped a return across any
recorded gap; one 32.6 h `downtime` gap covered the window, and every
figure came back absent with n = 0. Yet the window held 2,095 final BTC
bars, 2,088 of them handed back by the venue after the outage. Real prices:
the gap says capture was not listening, not that they are false. The grid
now takes each bucket's closing bar, so every return is two real closes
exactly one bucket apart, and backfill is a share on the figure.

| | typed in the design | derived | 95% interval |
|---|---|---|---|
| ρ BTC/ETH | 0.79 | 0.70 | [0.55, 0.81] |
| ρ BTC/HYPE | 0.47 | 0.41 | [0.18, 0.60] |
| ρ ETH/HYPE | 0.51 | 0.55 | [0.35, 0.70] |
| ρ BTC/GOLD | 0.11 | −0.16 | [−0.40, 0.09] |
| ρ BTC/CL | −0.08 | 0.04 | [−0.21, 0.28] |
| ρ CL/XYZ100 | −0.37 | −0.25 | [−0.47, −0.00] |
| σ BTC, ETH, HYPE | 0.60, 0.73, 0.72 | 0.50, 0.58, 0.63 | |
| σ GOLD, CL, XYZ100 | 0.24, 0.47, 0.14 | 0.19, 0.50, 0.15 | |

Every figure: **n = 65, backfilled share 1.00**, the caption's warning as a
number. The intervals say which figures carry meaning: BTC/GOLD's sign is
not established over 65 returns, which a bare 0.11 did not show.

## The ledger's history and fold, deployed on the real master — 2026-09-25

*`ledger-events` and `ledger-fold` deployed at 19:08 UTC: release binaries
first, then `events_secs = 300` and the two fold tolerances in the local
configuration, then the ledger alone restarted. Capture read the same
document before and after the keys were written and never restarted
(`pid 28826` throughout), which is decision E8 held live.*

- **The history walked**: no fills, no funding payments (reach *unknown*,
  so not recorded: there is no evidence either way), and the one ledger
  update the account holds — a `send` on 2026-08-23 — with reach
  *consistent*. One page each, no miss, no stall, no unknown type.
- **The fold**: no books; cash **+144.9 USDC into the main dex**, the
  `send`'s effect; equity not held, for three stated reasons (no mark, and
  collateral in spot on both dexes, a unified account).
- **A restart resumes from the record**: the next pass asked from the
  newest recorded update, inclusive, and archived that page again — two
  rows in the archive, one distinct — and the fold's cash stayed 144.9,
  not 289.8. The one-row-per-event read held on the real record.

## What the candle stream says about a bar's close — 2026-09-25

*The operator's tape, Hyperliquid 1m candles, 2026-09-23 to 19:58 UTC on the
25th. Capture was live from 05:00 on the 25th after a 32.6 h outage; the
bars before that were handed back by the boot walk. Read to decide why
every figure `derive-statistics` produced said backfilled 1.00.*

- **The stream never sends a bar final.** Hyperliquid's candle message
  carries no closed flag (`t, T, s, i, o, c, h, l, v, n`). 189,398 forming
  rows against 37,389 final ones; BTC's 1m bars from 05:00 to 19:00 hold
  **11 finals in 15 hours**, against 60 an hour before capture went live.
- **The stream does not reliably speak at the close.** Of 860 live minutes,
  the share with a row received at or after the bar's close: BTC 323, ETH
  205, HYPE 237, CL 209, XYZ100 103, GOLD 43 (of 834). Finality judged by
  receipt against `T` catches these and no more.
- **A walked page's newest bar is open.** 10 to 12 bars per ticker were
  filed final and received before their own close: the boot walk reaching
  the present, under the rule legacy also held (`from_walk || recv >= close`).
- **Capture is heard at the closes.** Each of six tickers had a forming row
  within one minute of 29 of 30 half-hour closes over the live span, and the
  venue-wide stream the same 29.

So the backfilled 1.00 on the measured windows was **true**: they lay before
capture went live. What the share could not have said is anything else: a
final bar only ever arrives by walk, more than a width after its close, and
the old test (receipt against close) marked every one. **And the live hours
are missing from the grid entirely**: the 30m derivation over the last 14 h
has n = 0 on every instrument, because nothing settles a live bar until the
next boot or gap walk. `heard-at-the-close` fixes the judgement and the open
bar; settling the live bars is the next change.

## The bound scales with partitions, and a quiet one is now listed once — 2026-09-26

*The re-measurement `todo.md` asked for "past 1,000 segments".* The candle
history walk reaches back to 2020-08-19, so `var/tape/kind=candles` holds
**4,463 segments in 2,230 date partitions**. The other kinds hold 4 to 9.
Release build, warm page cache, the real tape:

```
  kind      segments  partitions   unwritten   list    list+stat   bound cold   bound warm
  candles     4,463      2,230      28.2 ms   72.0 ms   76.6 ms     345.6 ms    108.4 ms
  quotes          5          4       50 µs    91 µs     96 µs        1.0 ms      148 µs
```

**The 2026-09-24 extrapolation was 8× low.** It priced the warm bound at
~3 µs a segment (~13 ms here). The real cost is ~24 µs a segment, because it
scales with *partitions*: `partitions()` reads every directory to find the
segments, `list_segments` reads each one again, and `Bound::of_cached` asked
`unwritten` first, which walked it all a third time. The tower asks every
second. The launchd tower had used 118 CPU-minutes in about 9 hours (~21% of
a core).

**The fix is `galata_segments::ListingCache`**: each directory's entries,
keyed by its own mtime, which `rename` moves (POSIX: "rename() shall mark for
update the st_ctime and st_mtime fields of the parent directory of each
file"). Git's untracked cache rests on the same fact and meets the same
hazard, a change in the same mtime tick ("racily clean"). The guard here is
clock-free: a listing is trusted only if its directory is more than 2 s older
than the newest directory seen in the same walk. Any later write is stamped
at least that late.

```
  kind      unwritten → cached    bound cold   bound warm (before → after)   dirs re-read a warm pass
  candles   36.6 ms → 7.5 ms       262 ms       108.4 ms → 19.3 ms            61 of 2,231
  quotes    88 µs → 37 µs          0.7 ms       148 µs → 44 µs                2
```

**The 61 re-read directories are the rule working.** The candle tape was
rebuilt about 44 minutes before this, all partitions within about 40 s, and
nothing has been written since. So everything stamped within 2 s of that
newest mtime stays racy until something newer lands. What remains of the
19 ms is one `stat` per directory and one per segment. The per-segment `stat`
is kept on purpose: it is what the bounded-view spec rests a replaced
segment's label on.

**Also found:** a hand-started `target/debug/galata-tower` (pid 299, started
2026-09-25 12:05, orphaned) was still running beside the launchd one, with 340
CPU-minutes. The installer stops a hand-started tower by the pattern
`target/release/galata-tower$`, which a debug build does not match.

## The three lock trials, explained — 2026-09-26

*The 2026-09-24 section "And three trials that did not" left three failures
unexplained.* The session transcript has the trial scripts and the tools' own
log lines. The holder was `fcntl.flock(f, LOCK_EX)`, then `print('held')`,
then **`time.sleep(N)`**:

```
  trial   started     holder   the tool's own log line                            after launch
  A       10:17:58    3 s      retain --delete  10:19:04.96  exit 3, "0 partitions"   ~60 s (its first launch since the 10:15 build)
  B       10:19:19    3 s      retain --delete  10:21:21.19  exit 3                   ~120 s
  C       10:21:35    4 s      compact          10:22:25.63  compacted 4,780 → 13     ~50 s
                               retain --delete  10:22:25.64  exit 3                   5 ms after compact
```

**In every failing trial, the tool reached `flock` after the holder had let go.**
The holder held for 3–4 s. The binary sat 50–120 s before running a line.
Trial C's script ran `lsof` on the lock file right after the tools, still
inside what should have been the hold, and it printed nothing: no process had
the file open. The retain run 5 ms after compact did not stall, because its
first-launch assessment had already happened in trial A. From 10:23 onward
no launch stalled, and every trial refused: the 46 trials, holders of 6 s and
1.5 s, the same binaries, the same inode.

The delay is macOS assessing a freshly linked executable (`syspolicyd`, the
process in `_dyld_start` until the verdict). The same session measured it an
hour later, for a test binary that sat there for over five minutes. It is
documented well beyond this machine: [mjtsai, 2025](https://mjtsai.com/blog/2025/04/30/why-some-apps-sometimes-launch-extremely-slowly/),
[openai/codex#17447](https://github.com/openai/codex/issues/17447).

**`flock` through `File::try_lock` was right every time.** What was wrong was
a check whose holder held **for a duration**, which a slow launch can outlast.
`tests/holds.rs` has never had that flaw: its holder holds until the parent
closes its stdin, and the parent acts only after reading `HELD`. It is now a
requirement (`segment-store`: *a cross-process hold is checked with a holder
that holds until released*). The remedy for the stall itself is the P3
Developer Tools exemption in `todo.md`.

## Every deletion, audited after the compaction loss — 2026-09-27

*After `a-contained-page-is-not-a-duplicate`.* Six calls outside tests delete a
file, and each is safe once compaction proves duplicates:

| where | deletes | why it cannot lose the record |
|---|---|---|
| `galata-segments/src/compact.rs` `remove` | compaction's originals; proven leftovers | originals only after the merged replacement is durable; a contained segment only when every row is in its container |
| `galata-segments/src/writer.rs` (two) | a writer's own temporary files | never a committed name |
| `galata-datawatch/src/record/mod.rs` | the clean-shutdown marker | holds no rows |
| `galata-datawatch/src/tape/rebuild.rs` | this venue's tape segments of the receipt days rewritten | the tape is a rebuildable cache; exact footer labels; after the new segments are committed (since `a-replacement-never-leaves-a-hole`) |
| `galata-datawatch/src/bin/galata-retain.rs` | whole partitions past a horizon | only with `--delete`, only past a declared horizon (none is declared here) |

**Only the archive is compacted** (`galata-compact` reads `paths.archive`; the
tape and the ledger never are), so the loss was the archive's alone. It was
confined to 1m `candleSnapshot` pages the settle fetched mid-stream. The coarse
history the boot walk fetches (1h, 4h, 1d) survived, because it is written
before live segments open, so it is never contained: 09-25 still holds 18 pages
of each width (90,027, 57,831 and 18,021 bars).

The deletion code had not changed. The writers around it had, and nothing made
anyone look again. `scripts/check-deletion-paths.sh` now fails on any deletion
not listed with its reason.

## The settled bars, recovered by import — 2026-09-27

*After `recover-the-settled-bars`.* The pages compaction deleted could not come
back from a restart. The live width resumes from the record's receipt
watermark, which was today, so the restart's walk asked 1m only from
there. Bars removed from inside the durable span are invisible to a
receipt watermark. Only the declared coarse widths re-ask their whole reach.

They came back through the rescue path instead: one `candleSnapshot` 1m page
per coin, `startTime` 0, into `var/rescue/2026-09-27-settled-1m/` with a
manifest, taken in by one `--import` capture boot (`pages=6`):

| coin | bars | first bar (UTC) | last bar |
|---|---|---|---|
| BTC | 5,151 | 09-23 15:50 | 09-27 05:40 |
| ETH | 5,148 | 09-23 15:53 | 09-27 05:40 |
| HYPE | 5,009 | 09-23 18:12 | 09-27 05:40 |
| xyz:CL | 5,080 | 09-23 17:00 | 09-27 05:39 |
| xyz:GOLD | 5,146 | 09-23 15:55 | 09-27 05:40 |
| xyz:XYZ100 | 5,151 | 09-23 15:50 | 09-27 05:40 |

The venue returned 5,009–5,151 1m bars per coin, reaching back about 3.5
days; the first bar differs by coin. So settled 1m bars older than 09-23 15:50 that
compaction removed are beyond reach. Each earlier day's finals now exist only
as far as its surviving pages hold them. The pages carry today's receipts under
the venue's own sequence, so the hourly tape projection picks them up with
today's receipt day. Two restart gaps (the mistaken restart and the import
boot, about a minute each) are in the record as downtime. The live stream
covered both, and the imported pages cover their bars.

After the 07:40 projection the tape held a final 1m bar for every minute of
09-23 to 09-26 (1,440 distinct minutes a day, all six tickers present).

`fundingHistory` pages lost the same way need no rescue: funding is forward-paged
from any start, so a walk with `walk_funding_days` fetches them again whenever it is declared.

## A judge on the old rule — 2026-09-27

*After `say-which-binaries-are-stale`.* The compaction fix was deployed by
rebuilding `galata-compact` alone. The release `galata-watch`, built 09-26
15:42, still counted a segment inside another's range as an interrupted
compaction. From the 07:05 run on, `judge-the-record` failed with 235 findings
in today's candles. On the same record, the watcher built from current source
reported *nothing to report* (34 partitions). All ten workspace binaries were
rebuilt at 07:13, and the release watcher now agrees.

`install-services.sh --status` now has a BUILD section. Each deployed binary
is listed as current or as STALE, naming the first commit after its build that
touched its sources. It was proved on `galata-watch`'s mtime:

| build time | first source commit after | reads |
|---|---|---|
| 05:00 | `4ef6bbb` touched only a test, so skipped; `66c64d5` | STALE, `66c64d5` |
| 06:00 | `66c64d5` (the fix) | STALE, `66c64d5` |
| 06:10 | none (`78f2125` scripts, `a5dbab3` docs) | current |

On its first run it read the deployed tower copy (09-26 22:24:20) as STALE,
naming `8544ce1`. That is a near miss: the copy was built from the dirty tree
that became `8544ce1` seconds later (`galata-tower.source` says
`c428cc5-dirty`), so it likely holds `--version`. What it certainly lacks is
`d3d3a8e` (22:59, `--check-config`), the same fact RESTART reports as "this
tower predates --check-config". A build from uncommitted work reads stale
until it is rebuilt from the commit, which errs the safe way. The installer
copies the tower with `cp -p` from now on, so the copy keeps its build time.

The gate had stopped passing, and running it found that. Since `71c8a1c` it
had failed twice over. `check-config.sh` was named like a guard, so the gate
ran it with no argument, and it exited 2 on its usage line. That failure also
stopped the gate before `check-secret-reach`, which refuses the
`GALATA_CONFIG` read the same commit added to `config/mod.rs`. The script is
now `vet-config.sh`, and the read goes through `FileSource::from_env`. So
`--check-config` refuses both variables set, as the load does. It also refuses
a document variable alone: it used to judge the default file instead of the
document named.

## The hourly hole in the tape — 2026-09-27

*After `a-replacement-never-leaves-a-hole`.* The tower logged, once an hour
for as far back as its log goes, "the tape's bound went backwards; the store
was replaced", for every kind, with the bound falling to 09-22 07:30. That is
the newest segment in `date=2026-09-22`. A replacing rebuild removed the
segments it planned to replace before writing their replacements. No reader of
the tape takes the shared hold (the tower, `tape::reader`, research's scans),
so the rebuild's exclusive hold kept nobody out.

Measured on a copy of the real record, running the lane's own call
(`--replace hyperliquid 2026-09-24 2026-09-28`) with the tape sampled every
50 ms:

| order | run | segments listed (baseline 6,729) | bound below its start |
|---|---|---|---|
| remove, then write (deployed release build) | 97 s | **16** at the lowest | **67.3 s** |
| write, then remove (debug build) | 445 s | 6,729 at the lowest, 6,733 at the highest | never |

For two-thirds of every hourly run, four receipt days were missing for
anything that read the tape. A write failing after the removal would have left
them missing until the next run. Now the run commits first, then removes what
it planned, skipping every path it just wrote. An unchanged day comes back
under the same name, renamed atomically over the old file, and without the
skip the reorder would delete the run's own output (the new test catches that,
as does the existing convergence test). The cost is a moment where both copies
are listed (at most 4 extra segments measured), and the next run removes any
duplicate a crash leaves.

The deletion guard had a gap, found when this change's test used
`remove_dir_all`. It read each file up to a literal `#[cfg(test)]`, and three
test modules open with `#[cfg(all(test, feature = ...))]`. It now stops there
too, but not at `any(test, ...)`, which compiles outside tests.

## Today's closed hours, compacted — 2026-09-27

*After `compact-closed-hours`.* Capture flushes every 2 s (legacy's measured
choice: a longer flush is a larger crash gap), so today's partitions held
**130,906** segments by 19:20. Every reader of today listed them: the tower's
once-a-second frontier (a steady 14% CPU, 41% at a peak), each hourly
projection, `fseventsd` and Spotlight (70–130% CPU during the soak).
Compaction touched only closed days.

`galata-compact --closed-hours` also merges each of today's hours that ended
at least 5 minutes before the run, grouped by the hour a segment's range ends
in. On a copy of the live archive at 19:20:

| | before | after |
|---|---:|---:|
| today's segments | 130,906 | 2,299 |
| today's rows | 1,624,821 | 1,624,821 |
| a frontier-equivalent listing | 416 ms | 9.2 ms |
| `galata-watch` | | nothing to report |

The 2,299 left are 110 hour merges and the open hour's flushes. Deployed the same evening. The first hand-run on
the live archive at 20:06 took today from 136,661 segments to 988 in 33 s
(release build), `galata-watch` reported nothing, and the tower's CPU fell
from a steady 14% to 4.3% over the next minute. The lane now
compacts hourly at :20. Each run still folds every closed day, so the 00:20 run
does last night's work.

**Found on the way: the judge judged writers mid-run.** `galata-watch` opens
segments to prove nesting and checks the tape's sequence ranges, but it took
no hold. Both writers leave a moment where a replacement sits beside what it
replaces: compaction before its removals, and the replacing rebuild before its
own since `a-replacement-never-leaves-a-hole` (this morning). A judge in that
moment would report an unfinished run as an interrupted one. Hourly
compaction made the moment hourly, and a slow projection (31 min, 09-26)
reaches the :05 judge. The judge now holds both stores shared and waits up to
50 minutes. Proved on the live archive: with the archive held exclusively for
4 s, the judge logged that it was waiting, then reported nothing, 5.5 s in all.

## A reinstall raced launchd — 2026-09-27

*After `a-reinstall-waits-for-launchd`.* Reinstalling the lane failed twice
today with `Bootstrap failed: 5: Input/output error`, leaving it unloaded until
a retry. `launchctl bootout` returns before launchd has finished unloading a
job whose process is still exiting (the lane's server stops its engines
first), and `bootstrap` over a label still registered fails. Reproduced on a
throwaway agent that exits 5 s after SIGTERM:

| sequence | result |
|---|---|
| `bootout`, then `bootstrap` at once | `Bootstrap failed: 5`, exit 5, first try |
| `bootout`, wait until `launchctl print` fails, `bootstrap` | waited 5.2 s, exit 0, three rounds of three |

The installer now waits up to 30 s (launchd's default 20 s exit timeout, plus
margin) and refuses by name past that. The proof ran the installer's own
`wait_unloaded`, extracted from the script, not a copy.

## The hourly projection rewrote an unchanged tape — 2026-09-28

`leave-an-identical-segment`. After a boot walk, a receipt day holds years of
candle and funding history, so `--replace` over the last four receipt days
re-derives nearly every partition. The 15:40 run on production:

```text
  segments on the tape            10,063
  rewritten by the run            10,047
  byte-identical afterwards       10,058   (SHA-1, before and after)
  same name, other bytes               0
  new names / removed              5 / 5   (today's receipt day)
  run time, 2026-09-27/28     3 – 25 min
```

Each rewrite was a write, two `F_FULLFSYNC`s (Rust's `sync_all` on macOS) and
a rename. On an idle disk the syncs alone are about **11 ms a segment**, and a
byte comparison against the existing file is **0.03 ms**. The rename changed
every file's mtime and inode, so the label cache, the page cache and the
tower's layout check (58 s on its first call after the 12:40 run) all started
cold every hour.

Leaving an identical segment alone, on an APFS clone of the same archive and
tape (9,484,087 payloads → 13,232,449 rows in 10,047 segments):

| binary | run 1 | run 2 | segments touched |
|---|---|---|---|
| before | 162 s | 162 s | 10,047 |
| after | 41 s | 42 s | 0 |

What remains, 41 s, is reading and normalising four receipt days of the archive.

## How Hyperliquid's limiter answers a burst — 2026-09-29

`pace-by-the-venue-weight`. The venue states *"an aggregated weight limit of
1200 per minute"* per IP, `fundingHistory` 20 plus one per 20 rows, and
nothing about a window's shape, a burst or what a 429 carries. One probe from
this machine's IP, beside running capture, 06:38:35Z: full `fundingHistory`
pages for BTC from 2023-05-12, 0.1 s apart, to stop at the first 429 or at 50
pages; then `allMids` every 5 s until a 200.

```python
# the loop, in full apart from the HTTP helper (urllib, 20 s timeout)
for i in range(50):
    s, h, d, dt = post({"type": "fundingHistory", "coin": "BTC",
                        "startTime": 1683849600000 + i * 3_600_000 * 500})
    if s != 200: print(h, d); break      # never reached
    time.sleep(0.1)
```

| | pages | documented weight | elapsed | answer |
|---|---|---|---|---|
| the probe | 50 × 500 rows | 2,250 | 24.2 s | all 200 |
| the boot walk, 2026-09-28 01:03Z (capture log) | 6 small candle + ~48 funding | ≈2,300 | ≈30 s | first 429 |

- A 200 carries **no rate-limit header**: nginx, CloudFront and CORS only. No
  429's headers have been seen. `Retry-After` is claimed by third-party pages
  and not by the venue's.
- The venue took **≈1.9× its stated minute inside 24 s**, and refused at about
  the same total a day earlier. Both fit a bucket of ~1,700–1,800 above a
  20-a-second refill, and a window near 2,300. Two points do not separate
  them, and the probe stopped short of a 429 on purpose: legacy's rule, *the
  number the walk needs is one it can rely on*.
- So the walk paces at the **stated** 1,200, by each call's stated weight. The
  burst is slack a restart's small walk may use; nothing is paced to it.

**Deployed 2026-09-29 19:29Z.** The venue took 2,250 documented weight in 24 s
without a 429. Capture restarted with `walk_funding_days = 1300` enabled; the
funding walk is running as paced fills inside the live loop, no 429.

## Services start through `gv run` — against a scratch vault, 2026-11-16

`close-gv-cli-gaps`. `galata-vault-exec` existed because `gv run` could not be
trusted with a service's token: on 2026-09-25 the tower's token "read"
capture's password through it. The cause, read from galata-vault's source,
was narrower than "the owner key answers": `gv` entered token mode on
`GV_TOKEN` only, ignored `GV_TOKEN_FILE`, and went on as the owner. The fix is
in galata-vault, and this is what `run-service.sh` does with it.

**Not the service machine, and not a release.** A `gv-server local` on a
scratch data directory at `127.0.0.1:8750`; a scratch `GV_HOME` holding the
owner key, so the owner key is present exactly as on the real machine; `gv`
and `gv-server` built from the galata-vault tree at `7b54510` plus the
unreleased change, behind a one-line wrapper answering `--version` with
`0.5.0` because the tree still says `0.4.0`. launchd was not involved: the
start was `scripts/run-service.sh tower` from a shell, with a shell script
standing in for the tower binary. What follows is therefore true of the
scripts and of that `gv`; what it says about launchd is not yet measured.

```text
provision-vault.sh, mint-service-tokens.sh        three tokens, 0600, each with an id

token                 READER   DATAWATCH_HYPERLIQUID   DATAWATCH_RH_CHAIN
tower                 reads    refused                 refused
capture-hyperliquid   refused  reads                   refused
nats                  reads    reads                   reads

mint-service-tokens.sh, again                     revoked the token it replaces
  the tower's previous token                      the token was not accepted: it is unknown, revoked, ...
  the tower's new token                           reads

run-service.sh tower (the stand-in)
  handed                                          GALATA_BROKER_PASSWORD_READER, and no other
  the pid launched and the pid the program saw    the same
  SIGTERM at the launched pid                     received by the program

run-service.sh capture hyperliquid, with the tower's token in capture's place
  exit 1; galata-datawatch never started          this token's allow-list does not include
                                                  GALATA_BROKER_PASSWORD_DATAWATCH_HYPERLIQUID

run-service.sh --check, GALATA_VAULT_BIN at a gv reporting 0.4.0
  refused                                         is gv 0.4.0, and 0.5.0 is required

mint-service-tokens.sh, gv answering {"scope":"read"}
  exit 1; nats.gvt and nats.id byte-identical     no temporary file left

galata-token-expiry, a token minted today         1826396693 2027-11-16 364 ok
```

- **The wrong token is refused by name, before the service exists.** The
  first version of this run was not: `gv run --only B` with a token for `A`
  started the command *without* `B` and exited 0, because the SDK's named
  read left out a name outside the allow-list instead of refusing it. Nothing
  leaked, and a service would have started with no password. That is fixed in
  galata-vault in the same change, and is why the floor below is 0.5.0 and
  not "whichever release reads a token file".
- **Token mode writes nothing and asks for nothing.** With an empty `GV_HOME`,
  `env -i`, and the default credential store, `gv run` delivered the secret,
  created no file and did not block. Under launchd this is still to be seen.
- **The floor is the only thing between these scripts and the old
  behaviour**, so `check-service-secrets.sh` runs it against stub versions,
  and `test-guards.sh` plants a lowered floor, a text comparison (under which
  0.10.0 is below 0.5.0), a surviving dash in a secret name, and a path into
  a galata-vault checkout. Each went red.

### With the published tools — 2026-11-16, later the same day

galata-vault **0.5.1**, not 0.5.0: 0.5.0 reached crates.io and nothing else,
because GitHub had retired the runner that built its Apple Silicon binaries,
so no installer for it exists. 0.5.1 is 0.5.0 plus that runner and dependency
updates. `gv` and `gv-server` for `aarch64-apple-darwin` from its GitHub
release, their SHA-256 matching the published ones, unpacked into a scratch
directory named by `GALATA_VAULT_BIN`. No wrapper: `gv --version` says
`gv 0.5.1`, and the floor accepts it. A fresh scratch vault.

```text
provision-vault.sh, mint-service-tokens.sh        three tokens minted from --json
run-service.sh --check vault                      ready: .../gv-server local
run-service.sh tower (a stand-in)                 handed GALATA_BROKER_PASSWORD_READER, and no other
run-service.sh capture hyperliquid, the tower's token
                                                  this token's allow-list does not include
                                                  GALATA_BROKER_PASSWORD_DATAWATCH_HYPERLIQUID
install-services.sh --status                      three tokens, 2027-11-16, 365 days, ok
```

### Under launchd — 2026-11-16, 21:17Z

A first install on this machine: `gv` and `gv-server` 0.5.1 put in
`~/.cargo/bin` by the release's own installer scripts, `GALATA_VAULT_BIN`
unset, a new vault project, three generated broker passwords, and
`install-services.sh` for all five. The owner key is in this user's keychain.
Read from each job's own process, names only:

```text
job                   launchd's pid runs   holds
nats                  nats-server          GALATA_BROKER_PASSWORD_DATAWATCH_HYPERLIQUID,
                                           ..._DATAWATCH_RH_CHAIN, ..._READER
capture.hyperliquid   galata-datawatch     GALATA_BROKER_PASSWORD_DATAWATCH_HYPERLIQUID
tower                 galata-tower         GALATA_BROKER_PASSWORD_READER
flows                 uv                   none, and no vault variable
vault                 gv-server            (the store itself)

install-services.sh --status                every service ready to start again;
                                            three tokens, 2027-11-16, 364 days, ok
```

- **launchd's pid is the service**, in every row: `run-service.sh` and
  `gv run` both exec. Capture connected to the broker as
  `datawatch-hyperliquid` and the tower subscribed to `status.>`, each with
  the one password it was handed.
- **No prompt and no refusal.** `gv run` in token mode started three
  services on a machine whose keychain holds the owner key without asking
  for it.
- The vault's own two variables pass through to each secret-holding service,
  as they did under `galata-vault-exec`: they point at that service's token,
  which reads nothing else.
- **Not done:** a SIGTERM at a launchd pid here. It was measured against the
  stand-in above; sending one to a live capture would cost a gap in the
  record to learn what `exec` already shows.

The first `flows` start refused four times, by name: `py/signals` is locked
to a `galata-research` checkout beside this one, and a new machine has none.
Cloning it there was the whole fix.

## Services in containers — before any service moved, 2026-11-24

`containerise-host-services`. Each service is to run in a container of its
own, under Apple's `container`, reached by the host's tailnet name. Every
figure below was taken before anything moved, so that the design rests on
what the tools do and not on what their documentation suggests.

**The service machine, and nothing of the deployment was touched.** The
Mac mini that hosts the deployment, 64 GiB and 18 cores (said here as an
earlier version of this section had it wrong); Apple container 1.7.1; the Tailscale app 1.104.7;
nats-server 2.15.3. Throwaway containers, scratch archives, stand-in values
for secrets. No agent was loaded or unloaded, and the vault was stopped
throughout. What follows is true of the tools on that machine. A second
tailnet device, tailnet ACLs and the clock after a sleep are not measured.

**Reaching a service from a container.** The reason a reached service
publishes on the tailnet address, and the reason `tailscale serve` is not
the path between containers.

```text
a container resolves the Mac's tailnet name            yes, to its tailnet address
a container -> an ordinary listener on that address    connected, 1 ms
the Mac itself -> tailscale serve, HTTP and raw TCP    answered, with the owner's identity headers
a container -> tailscale serve, by name and address    timed out, HTTP and raw TCP
a container -> a port published on the tailnet address
    by name                                            9.4 ms first, then 0.19 ms median, 0.58 ms p99 (300 requests)
    by address                                         0.18 ms median, 0.22 ms p99
the Mac itself -> that port on loopback                no answer
what the service sees as its caller                    the container gateway, whoever calls
```

**A secret handed to a container.** `container run` has no secrets option.

```text
-e NAME, inherited from the launcher's environment
    in a host argument list                            no
    in the container tool's state                      two files, mode 0644, while the container exists
    in `container inspect`                             printed
standard input, to an entrypoint that exports and execs (with-secrets)
    the service receives the value                     yes
    in the container tool's state                      no
    in `container inspect`                             no
    in a host process's arguments or environment       no
    SIGTERM at the `container run` process             reaches the service
    left beneath the service                           one defunct process: the writer, once done
```

**What a container can be given.**

```text
a file, read-write (-v file:path)                      works
a file, read-only                                      refused ("is not a directory"), or silently not mounted (:ro)
a folder, read-only (--mount ...,readonly)             works, and a write is refused
a folder's mode, seen inside                           kept (0700 stays 0700)
a folder's owner, seen inside                          root, whatever the image's user
writing to a 0700 folder as another user               allowed: the host user's rights are what apply
a new volume                                           mode 755, owned by root; the image's user cannot write
    after one `chown` as root                          writable, and it keeps what was written
no limit stated                                        4 CPUs and 1,024 MB
--memory below 200M                                    refused: "minimum memory amount allowed is 200 MiB"
.dockerignore                                          honoured: var/, target/ and .git are not sent to a build
```

**Building the image.** The release profile keeps debug information, and the
link is where the memory goes.

```text
builder at its default, 2 CPUs and 2 GB                the linker is killed (signal 9) linking galata-datawatch
builder at 8 CPUs and 12 GB                            51 s
a build that names no size                             the builder returns to its default, and its cache with it
```

**Capture, natively and in a container, side by side.** One instrument (BTC),
no broker, ten minutes, each into a scratch archive; the container at 2 CPUs
and 1 GiB. Trades are compared because each carries an id.

```text
                                        native         in a container
files written                           1,096          1,103
quotes segments (flush_secs = 2)        278            278
trades in the run                       1,548          1,548
distinct trade ids                      1,518          1,518      all in both, none in only one
receipt lag, quotes, p50 / p99          332 / 604 ms   318 / 533 ms
receipt lag, trades, p50                360 ms         339 ms
container receipt minus native, the same trade         median -17 ms, p10 -80 ms, p90 +7 ms
SIGTERM to exit                         0.13 s         0.15 s
"asked to terminate; stopping cleanly"  logged         logged
.clean-shutdown written                 yes            yes
last row before the stop                1.46 s         1.44 s     the same rows
the container's clock against the Mac's                inside the 76 ms it took to ask
```

The container did not receive later. The 17 ms in its favour is what two
connections to one venue differ by, not a property of containers.

**A tape rebuild of one day, natively and in a container.** 2026-11-18, nine
instruments, 151 MB of compacted archive, copied into a fresh root per run;
the container at 4 CPUs. `galata-tape-rebuild --replace hyperliquid
2026-11-18`.

```text
native, three runs                      30.5 s, 30.8 s, 30.6 s     peak 8.6 GiB
in a container given 4 GB               killed after 179 s          nothing written
in a container given 12 GB, two runs    18.5 s, 18.6 s             peak 6.5 GiB
the tapes                               2,291 files, 129 MB, byte for byte the same in all five

three days in one run, 2026-11-17 to 2026-11-20 (519 MB of archive), which is the shape of the hourly projection
native                                  58.9 s                     peak 10.2 GiB
in a container given 24 GB              60.6 s                     peak 8.2 GiB
the tapes                               2,306 files, byte for byte the same
```

The mounted folder is not what a rebuild waits on. Its memory is: a lane
given less than a rebuild holds does not run slowly, it is killed. Three
days hold little more than one (8.2 GiB against 6.5), so the limit follows
the largest day in the window, not the window's length.
That day held trades, a fifth of its rows, which are not captured from
2026-11-24; the figure for a day captured since is somewhat lower and not
yet measured.

**What was captured, and what it would be at fifty instruments.** One full
day, 2026-11-18, nine instruments; scaled linearly, which overstates it,
since the nine include the busiest markets.

```text
                rows       tape       at fifty: rows    tape
quotes          3.26M      71 MiB     18.1M             396 MiB
trades          1.09M      23 MiB     6.1M              125 MiB
marks           0.54M      10 MiB     3.0M              55 MiB
funding         0.54M      7 MiB      3.0M              39 MiB
candles         0.33M      7 MiB      1.9M              38 MiB     96% are updates to the forming bar
all             5.77M      118 MiB    32M               650 MiB
without trades                        26M               530 MiB    about 300 events a second on the bus
```

`trades` left the `series` line on 2026-11-24: nothing that runs reads
them. `quotes` stays: the top of book as it moved can be fetched from
nowhere afterwards.

## The scheduling lane in its container — its first runs, 2026-11-24

`containerise-host-services`. The first service moved: `flows` listed in
var/containers.conf at 4 CPUs and 12 GB, installed as `com.galata.flows`,
from the images built at `65aa324`. The same Mac as the section above, where
capture has not run since 2026-11-19, so nothing new was arriving to project.

```text
the launchd job's process                    container
the container                                running, 4 CPUs, 12,288 MB, no twin
flows registered                             5 (derive-the-signals and update-the-reference are not in the image)
published ports                              none
its environment                              no password, no token, nothing of the vault's
first start                                  made the volume galata-flows-state and a 0700 copy of the configuration

compact-the-archive                          completed, 6.7 s
project-the-recent-days                      completed, 1.4 s        nothing in its window to project
rebuild-one-day, 2026-11-19                  FAILED after its three retries, 13 min 54 s
    the day's five market datasets           rewritten on the first attempt, peak 8.1 GiB, no memory kill
    against a clean native rebuild           byte for byte the same, all five
judge-the-record                             FAILED, 9 findings
the 23:20 compaction, queued behind the rebuild   ran when it ended: one writer at a time, as declared
```

**Neither failure is the container's.** Both name the same nine pairs of
segments in `var/tape/kind=signals/date=2026-11-18`, which claim overlapping
sequences. They were written natively on 2026-11-18, and the judge run
natively against the same record reports the same nine. The rebuild writes
its day, then checks the tape, finds them, and exits 1; so on this record
every rebuild fails after doing its work, in a container or out of one.

**With the signals partition out of the tape, both pass.** `kind=signals`
was moved whole to `var/tape.set-aside/`, with nothing deleted and a note
beside it; signals are set aside for now.

```text
judge-the-record                             completed, 1.6 s        nothing to report
rebuild-one-day, 2026-11-19                  completed, 20.7 s       peak 8.1 GiB, no memory kill
    the day's tape, before and after         byte for byte the same
project-the-recent-days, on its schedule     completed at 23:40, 1.1 s
```

Not shown here: the tape's frontier advancing under the lane, which needs
capture to be running.

## Carrying secrets between two vaults — against throwaway vaults, 2026-11-25

`containerise-host-services`. `carry-secrets.sh` is for the secrets that live
nowhere but a vault: a ledger's account addresses and its fingerprint key,
which the ledger's record is keyed by. The broker's passwords are in
var/broker.env and are imported, not carried.

**Not the deployment's vault.** Two `gv-server local` (0.5.1) on scratch data
directories at loopback ports 18751 and 18752; one project named
`galata-datawatch` in each, under a scratch home apiece, with
`GV_CREDENTIAL_STORE=file`, so the owner keys were files there and the
Keychain was never touched. Five secrets in the source: three shaped like the
deployment's (a password, an address, a 64-hex key), one ending in a newline,
and one that is not text (0xff 0xfe 0x00 'A' and two newlines).

```text
what gv does with a value's end                  `set` stores its input as given; `get` prints it with nothing added
a second project of the same name, one home      refused: "a project named … is already configured here"
a vault's data directory at mode 0755            refused by gv-server: it must be 0700

carry, with GV_TOKEN_FILE and GV_SERVER set in the caller's environment
    all five                                     carried, and the same in both vaults, byte for byte
    a value in what it printed                   none
a name the source does not hold, among others    refused; nothing set in the destination
"no" at the pause                                refused; nothing set in the destination
an environment carried onto itself               refused

--pause, with the source vault stopped while the values waited
    the source answers                           no
    all five                                     arrived, the same as the copy checked against the source
    a value in what it printed                   none
```

Not measured: that no value is in a host process's arguments while it waits.
The check counted its own search, and the search of the test's folders was
stopped when it read the test's own named pipe. By construction a value goes
from `gv get` to `gv set` on pipes, and neither is given one as an argument.

## The hosted vault, provisioned fresh — 2026-11-25

`containerise-host-services`, design D12. The vault this deployment ran
itself is retired and its keys deleted: the owner key in the Keychain, the
recovery kit, the three service tokens and `gv`'s local state. Nothing was
carried out of it. The hosted vault (galata-vault's `deploy/apple-container`)
was initialised and started by the maintainer; this Mac publishes it on
loopback 8750 and behind `tailscale serve` on the tailnet name.

```text
var/broker.env                         filled from config/secrets.env.example, three new random passwords, 0600
provision-vault.sh <https tailnet name>
    the project                        created, pinned to the vault's https:// tailnet name
    galata-datawatch/prod              created; all three broker passwords set
required-secrets.sh --missing          ok: the project holds every secret a service reads
mint-service-tokens.sh                 nats, capture-hyperliquid, tower; expire 2027-11-25

each token, its own secret             over loopback 8750     at the https:// tailnet name
    nats, all three                    the same as var/broker.env, byte for byte, both ways
    capture-hyperliquid, its own       the same, both ways
    tower, the reader's                the same, both ways
tower's token, asking for capture's    refused: not in this token's allow-list
capture's token, asking for reader's   refused: not in this token's allow-list
run-service.sh --check                 nats, capture hyperliquid and tower: ready
```

A token minted under the `https://` name reads over loopback, so the
launchers need no tailnet to start a service here. Not measured: a read
with Tailscale stopped, which would interrupt this Mac's tailnet.

## The broker and capture in containers — their first starts, 2026-11-25

`containerise-host-services`, tasks 6 and 7. `nats` listed at 1 CPU and
256 MB and `capture:hyperliquid` at 2 CPUs and 2 GB; both installed as their
launchd agents from the images built at `65aa324`. `[broker] url` in the
deployment's configuration names this Mac's tailnet name. Neither had run
since 2026-11-19, and nothing natively was replaced.

```text
the broker
    the launchd job's process                    container
    published                                    on the tailnet address only, port 4222
    from this Mac, at the tailnet name/address   NATS 2.15.3 answers, auth required
    from this Mac, on loopback                   refused
    from this Mac, at its local network address  refused
    from another container, name and address     answers
    reader, its own password                     +OK, PONG
    reader, a wrong password (Mac, container)    -ERR 'Authorization Violation'
    capture's user, the reader's password        -ERR 'Authorization Violation'
    reader subscribing to markets.>              -ERR 'Permissions Violation'
    reader subscribing to status.>               8 messages in 8 s, status.hyperliquid
    its three passwords: container tool's state, `container inspect`, host processes    none, none, none

capture
    connected                                    to the broker at the tailnet name, publishing
    its password, inside the container           held by galata-datawatch alone; no other vault name
    its password: container tool's state, `container inspect`, host processes           none, none, none
    archive files                                +29 in 20 s

the broker stopped with one SIGTERM, capture running
    the broker                                   "Initiating Shutdown", exited; launchd restarted it at once
    capture                                      the same process throughout; archive +11 files in 6 s
    capture's connection                         disconnected, then connected again within 1.1 s
    publishing afterwards                        4 status messages in 4 s

capture stopped with one SIGTERM
    "asked to terminate; stopping cleanly"       logged
    .clean-shutdown                              written in the same second
    the container gone                           0.2 s after the signal (launchd allows 20 s)
    launchd                                      started it again, last exit 0, publishing within 1 s
```

**Three signals are a kill, not three stops.** On the first restart three
SIGTERMs reached capture's `container run` inside a second (an operator
error, not launchd's). Apple's `container run` answered "Received 3
SIGINT/SIGTERM's, forcefully exiting", and capture logged no clean stop for
that run: at most its last two seconds of unflushed rows were lost, and its
next start covered the window as a gap. launchd sends one signal, which
stops it cleanly as above. Anyone stopping a containerised service by hand
sends one, and waits.

Not measured here: the broker refused while the tailnet is down, and capture
starting with the tailnet down. Each would take this Mac off the tailnet.

## The final shape — 2026-11-25

`containerise-host-services`, tasks 3.4, 3.6, 4.2, 8.1 and 8.4. The same Mac,
with the broker, capture and the lane in their containers since the morning,
and the hosted vault restarted once at midday.

**The clock.** Each container's clock against the Mac's, the best of five
asks; the error is half the round trip. The broker's image has BusyBox's
`date`, which prints whole seconds, so its figure is taken at the tick of a
second instead.

```text
the Mac's own setting                        never sleeps on power (sleep 0); no sleep logged since 2026-11-22
                                             autorestart 0: after a power cut it stays off until switched on
gw-api, up 3 days                            +15.7 ms   (+/- 20.5 ms)
galata-capture-hyperliquid, up 5 hours       +19.7 ms   (+/- 24.1 ms)
galata-nats, at a second's tick              +15.1 ms   (+/- 22 ms, four the same)
galata-flows, up 17 hours                    +23.1 ms   (+/- 29.1 ms)
galata-vault, up 3 hours                     +19.9 ms   (+/- 25.5 ms)
```

Every container agrees with the Mac to within the asking, and the one up
three days agrees as closely as the one up three hours. After a sleep and
wake is not measured: this Mac has not slept, and is set not to.

**The lane on a running capture.** Its own run list (`container exec
galata-flows cereyan runs ls`), and the tape it wrote.

```text
every hourly run from 12:20 to 15:40          completed
    project-the-recent-days                   9.3 s to 12.7 s
    compact-the-archive                       5.3 s
    judge-the-record                          2.1 s to 2.2 s
today's quotes in the tape, after 14:40       945,788 rows, up to 14:40:00
                     after 15:40              1,260,866 rows, up to 15:39:59
```

The quotes start at 10:54:16, when capture first ran in its container:
there was none on this Mac from 2026-11-19 until then, and quotes cannot be
fetched afterwards. Funding's time is the settlement it belongs to and marks
carry none, so both read as stopped by their times and are not: their rows
were received up to 15:39:59, as on 2026-11-18. The tape's file names name
the capture run that wrote them, not the span they hold.

**The final limits.** What each service was seen to use, against what it is
given.

```text
                          in use                        given        from
flows                     0.55 GiB between runs;        4, 12G       a day's rebuild: 6.5 and 8.1 GiB; the
                          1.82 GiB at the 16:40                      three-day projection: 8.2 GiB (above)
                          projection, whose window
                          held quotes for today only
nats                      27 MiB                        1, 256M
capture:hyperliquid       210 MiB, nine instruments     2, 2G        room for fifty, if it grows with them
ledger                    none declared                 not set
galata-vault              35 MiB                        4, 1G        galata-vault's own
gw-api, gw-lane           17 MiB, 410 MiB               4, 1G each   galata-watcher's own
the image builder         9.8 GiB while idle            8, 12G       up since the last build
together                                                17.25G, and 29.25G with the builder, of 64 GiB
```

Compaction and the judge stayed under 0.6 GiB through the hour sampled.
The builder holds its memory until it is stopped (`container builder
stop`); nothing else is near its limit.

**No line, no start.** With the native starts removed, a service is refused
by name when its line is missing, before anything is started or written.

```text
--check, with var/containers.conf as it is    nats, capture hyperliquid and flows: ready; the tower (native): ready
--check, with every line gone
    nats                                      REFUSED — … states no CPU or memory limit for nats, so it does not start
    capture hyperliquid                       REFUSED — … for capture:hyperliquid, so it does not start
    flows                                     REFUSED — … for flows, so it does not start
--check, with no file                         REFUSED — no var/containers.conf, so no CPU or memory limit is stated for flows
--status, with every line gone                RESTART: NO for each; CONTAINER: "NO — no CPU or memory limit for …"
the containers running, before and after      the same seven
```

**The three specs, scenario by scenario, against the running deployment.**
*Met* is seen on this Mac's deployment; *by stub* is held by a guard against
stand-ins, because the real case would stop more than it tests; *not seen*
is open, with the task that would see it.

```text
host-service-containers
  A service is started                    met       one container, galata-capture-hyperliquid; inside it pid 1
                                                    is `galata-datawatch hyperliquid` and nothing else
  A container exits                       met       the broker and capture, each stopped once: launchd started them again
  A leftover container holds the name     not seen  removed by the launcher before each start, and by the installer;
                                                    no real leftover has been met since
  Capture cannot see the ledger's record  met       capture mounts /app/var/archive, /app/var/status, /app/config only
  The broker cannot see the record        met       the broker mounts /etc/galata only
  A native reader sees what a container
    wrote                                 met       the archive's newest files, listed natively, seconds old
  The ledger's record is not owner-only   met       2026-11-26 (add-hyperliquid-portfolio-margin-state 6.5):
                                                    made 750, the ledger stopped and was refused at each
                                                    start, naming var/ledger and 750; restored, it ran
  Capture is stopped                      met       one SIGTERM: a clean stop, .clean-shutdown in the same second
  The container is gone after a stop      met       0.2 s after the signal
  A stated limit is applied               met       for the three running services, as stated; the ledger has no line
  No limit is stated                      met       refused by name, each service (above)
  The image is missing                    met       "no image galata-absent:latest — scripts/build-images.sh"
  Checking a service                      met       ready, and the same containers before and after
  The container tool is stopped           by stub   check-container-launch.sh; stopping it here stops every container
  The status report                       met       state, image, tree and limits for each
  A service is not running                met       a stated ledger line with no container: "not running"

host-service-addressing
  A container on the host connects        met       capture to the broker at the tailnet name
  A native process on the host connects   met       the reader, +OK and PONG
  Loopback                                met       refused
  The local network                       met       refused at the Mac's local address, asked from the Mac itself
  Capture publishes nothing               met       no published port
  The jobs lane's own interface stays
    inside                                met       no published port; it answers inside the container
  The tailnet is down                     met       refused at each attempt, "the tailnet is down"; nothing on 4222
  The tailnet comes up                    met       started on launchd's next attempt, 5 s after (Tailscale stopped, below)
  The broker moves                        met       the first start was at loopback; the configured url changed and,
                                                    restarted, capture connected at the tailnet name, same image
  A wrong credential from the host itself met       -ERR 'Authorization Violation', from the Mac and from a container
  A right credential from another
    machine                               met       on a throwaway broker published as the broker is, from a
                                                    second device (task 3.5, 2026-11-26, "A second device, and an
                                                    ACL on a published port", below); its one identity holds no
                                                    grants, so the deployment's grants from afar are not seen
  The tailnet goes down while capture
    runs                                  met       since `capture-recovers-dead-connections`: the stream still dies
                                                    at the change, and capture finds it and archives again within
                                                    17 s, the silence a gap (Tailscale stopped and started again,
                                                    below); before it, UNMET
  Capture starts while the tailnet is
    down                                  met       restarted with Tailscale stopped, it archived 47 s later and
                                                    published once Tailscale was back, with no second restart

service-secret-delivery
  The tower's token cannot start capture  met       "this token's allow-list does not include
                                                    GALATA_BROKER_PASSWORD_DATAWATCH_HYPERLIQUID", exit 1
  A service starts with its secret        met       capture holds its password and no other vault name
  The service manager's signal reaches
    the service                           met       one SIGTERM at the job's process: capture's clean stop
  A value is in no argument list          met       none, for the broker's three and capture's
  No host process holds the values        met       none
  The container tool stores no value      met       none in its state, none in `container inspect`
  A value with a line break               by stub   refused by the secret's name, under --check (task 2.3)
  No galata-vault checkout                met       no script reaches for one (check-service-secrets.sh); provisioned,
                                                    minted and installed with the installed gv 0.5.1
  An older gv is installed                by stub   check-service-secrets.sh
  gv is not installed                     by stub   check-service-secrets.sh
  The deployment runs no vault of its own met       nothing installs one; --status lists none
  Minting the service tokens              met       three tokens, 0600, each reading its own names and refused others
  The mint result cannot be read          not seen  unchanged by this change: mint-service-tokens.sh refuses each
                                                    case before it writes; not run again here
  A token never enters a container        met       no token in any container's mounts or environment
  The vault is stopped when a service
    starts                                met       "the vault did not answer at http://127.0.0.1:8750" (task 2.6)
  The vault answers again                 not seen  launchd retries every 10 s; no service restarted while the
                                                    vault was down
  The vault stops while services run      met       the vault was down from 12:41 to 12:51 for its UI's reset; the
                                                    broker, capture and the lane ran on, untouched
  Capture starts with the tailnet down    met       its secret read over loopback, its container started (below)
```

Unmet: none when this was read. Since read again after Tailscale was
stopped (below): one unmet, the tailnet going down while capture runs. Not
yet seen: the leftover container, the ledger's mode, capture archiving after
a start with the tailnet down, the second device, the mint result, and the
vault answering again.

## Tailscale stopped — 2026-11-25

`containerise-host-services`, tasks 5.5, 6.3 and 7.4, with the maintainer's
go-ahead. Tailscale was stopped from its command line at 16:08:07 and
started again at 16:09:08; each service was sent one SIGTERM through
launchd. The broker, capture and the lane were running in their containers.

```text
16:08:07  Tailscale stopped
          capture, running            its venue stream went silent that second: the last quotes file
                                      before the restart was written at 16:08:08, and none in the 39 s after
16:08:22  the broker, one SIGTERM     exited; then, at each of launchd's attempts:
                                      "REFUSED — the tailnet is down (Tailscale reports 'Stopped') — start
                                      Tailscale; nothing is published on another address in its place"
          port 4222                   nothing listening, anywhere on this Mac
16:08:47  capture, one SIGTERM        a clean stop; a new container at 16:08:48, Tailscale still stopped:
                                      its secret read over the vault's loopback port
          the broker                  "did not answer: DNS error" — the tailnet name does not resolve
16:09:08  Tailscale started           (20 s after capture's start, inside its start-up fetches)
16:09:13  the broker                  started on launchd's next attempt, 5 s after; ready
16:09:41  capture                     one start-up history request failed: "error sending request"
16:10:02  capture                     subscribed; quotes archived again
16:11:30  capture, one SIGTERM        to publish again (below); subscribed at 16:12:14, 43 s after its start
```

**A network change stalls the container's open connections.** Capture's
live stream went silent the second Tailscale stopped and had not noticed
39 s later; a start-up request in flight across Tailscale's return failed
after half a minute. Quotes for the nine instruments are missing from
16:08:08 to 16:10:02, and capture recorded the windows as gaps, not as a
silent hole. Not established: whether a native capture loses its stream the
same way, and whether a running capture would have found its venue again
with the tailnet still down. Neither was waited for.

**A capture started while the broker cannot be reached never publishes.**
At its start capture connects to the broker once; if that fails it archives
and publishes nothing for the rest of its life ("events are not published
until this is fixed", `boot.rs`). Since the broker moved to the tailnet name,
a capture started while the tailnet is down is such a capture, and it stays
one after the tailnet returns, until it is restarted. It was restarted here.

**Every capture start spends about 40 s before its live stream.** It fetches
the minutes it was not covering, paced by the venue's weight (nine requests
a series), before it subscribes: 43 s at 16:11:31 with nothing wrong, 73 s at
16:08:48 with one request stalled. A restart's cost in quotes is that, not
the second its container takes.

## Tailscale stopped for three minutes, beside a native capture — 2026-11-25

`containerise-host-services`, task 7.4 again, with the maintainer's go-ahead
to find out whether the stall above is the container's. A native capture
(the same binary, BTC quotes only, no broker, a scratch archive) ran beside
the deployment's. Tailscale was stopped at 16:41:58 and started at 16:45:01.
Nothing of the deployment was restarted until the end. Sampled every 5 s.

```text
                                  the container's capture           the native capture
before                            2 to 3 quote files every 5 s      2 to 3 every 5 s
16:41:58  Tailscale stopped       silent from that second           unchanged throughout
                                  status still "connected"
16:44:16  its 8-minute handover   a new socket, Tailscale still
                                  stopped: quotes again
16:44:34                          the broker's connection dropped
16:45:01  Tailscale started       silent again from 16:45:03        unchanged throughout
16:45:02                          the broker's connection back
                                  by itself; the broker, never
                                  restarted, answering again
16:47:03  end of watching         silent 120 s, "connected"         stopped with one SIGTERM, cleanly
16:47:24  one SIGTERM             restarted; quotes at 16:48:09
```

**It is the container's.** The native capture on the same Mac, on the same
venue, in the same seconds, lost nothing when Tailscale stopped or started.
The container's lost its stream at each change, and a socket it opened while
Tailscale was stopped worked. So a change in the Mac's network kills the
connections a container already holds and spares new ones. The likely
mechanism, not verified: the NAT between the container's virtual machine
and the Mac drops its established flows when the Mac's network configuration
changes.

**Capture does not notice a dead stream.** Its status said "connected" for
the whole of each stall. It recovered once at its 8-minute handover and once
when restarted; nothing in between asked whether the stream still spoke.

**The record claims a window it does not hold.** Quote gaps recorded after
16:00, nine instruments each:

```text
16:08:06 -> 16:08:49   downtime    the first test: the stall, closed by a restart
16:08:49 -> 16:10:02   downtime    that start's fetches
16:11:30 -> 16:12:14   downtime    the restart to publish again
16:45:01 -> 16:47:26   downtime    the second stall, closed by a restart
16:47:26 -> 16:48:09   downtime    that start's fetches
```

16:41:58 to 16:44:16 is not among them. The handover replaced a silent socket
and claimed coverage across it, so for 2 min 18 s the archive says the nine
instruments were watched and nothing happened. A stall that ends in a
restart is recorded; one that ends in a handover is a silent hole.

**The broker rides it out.** Never restarted, it answered at the tailnet name
once the address was back, and capture's connection to it, made at its
start, came back by itself within a second of Tailscale.

## A broker that answers after capture has started — 2026-11-25

`capture-recovers-dead-connections`, task 4.3. A native capture (this
branch's debug build, BTC quotes only, a scratch archive) was started with a
`[broker]` at `nats://127.0.0.1:14222`, where nothing listened; 20 s later a
`nats-server` 2.15.3 was started there with the deployment's authorization
file and stand-in passwords made for the run and printed nowhere.

```text
17:30:36  capture started            "did not answer: Connection refused … asked again in the background"
17:30:56  after 20 s                 9 quote files archived; the line above once; the same process
17:30:56  nats-server started
17:31:07  capture                    "publishing: the broker answered", 11.7 s later, no restart
                                     (attempts at about 1, 3, 7, 15 and 31 s after its start)
17:31:12  as the reader, status.>    5 messages in 5 s, status.hyperliquid
          quote files                17, archiving throughout
          "did not answer" lines     1 in all: none per attempt
17:31:13  one SIGTERM each           both stopped cleanly, exit 0
```

Before this change the same start published nothing until a restart.

## Tailscale stopped and started again, on a capture that finds dead connections — 2026-11-25

`capture-recovers-dead-connections`, task 5.3, which is `containerise-host-services`
task 7.4 run again, with the maintainer's go-ahead. Capture in its container on
the image built from `3eb898f`; a native capture (BTC quotes, no broker, a
scratch archive) beside it throughout; sampled every 5 s.

```text
17:40:03  Tailscale stopped           the container's stream went silent that second, as before;
                                      the native one did not
17:40:18.9                            "the connection answered no keepalive within the venue's
                                      reply time: dead though it never closed" — connected again
17:40:19                              quotes again, 16.8 s after the last; no restart, Tailscale stopped
17:41:19  one SIGTERM, still stopped  a clean stop; the new start read its secret over the vault's
                                      loopback port, said once that the broker did not answer and
                                      would be asked again, and archived 47 s later, after its
                                      start-up fetches
17:42:07  Tailscale started           the stream went silent again, at the change
17:42:24                              "publishing: the broker answered" — no second restart
17:42:33.9                            dead though it never closed — connected again
17:42:34                              quotes again, 27.1 s after the last
```

Every silence over 5 s in BTC's and ETH's quotes in that window, against the
gaps the archive recorded:

```text
silence 17:40:02.88 -> 17:40:19.68   16.8 s   in a session_lost gap 17:40:02.88 -> 17:40:19.36
silence 17:41:19.32 -> 17:42:04.15   44.8 s   in a downtime gap     17:41:19.32 -> 17:42:03.77
silence 17:42:07.75 -> 17:42:34.84   27.1 s   in a session_lost gap 17:42:07.75 -> 17:42:34.42
silent holes                          0        (ETH's the same)
```

The same check over the first test's window finds the hole that test left:
16:41:58 to 16:44:16, in no gap. Each change of Tailscale's state still costs
the container's open connection; it now costs at most the keepalive interval
plus the reply time and a connection's start, and the record says so.

## Derive, before the adapter was written — 2026-11-24

Taken against `wss://api.derive.xyz/v3/ws` and `https://api.derive.xyz/v3`
with no credential, for `add-derive-options-venue`. The seven payloads these
were read from are verbatim under
`crates/galata-datawatch/tests/fixtures/derive_xyz/`.

**Volume: one socket, 630 s, 50 options and their 4 underlying indexes.** The
50 were the venue's most-traded options that day expiring after 2026-11-26, on
BTC, ETH, HYPE and SOL.

| channel | messages | bytes | per second |
|---|---|---|---|
| `ticker_slim.<name>.1000` | 31,134 | 17,091,287 | 49.4 msg, 27.1 KB |
| `spot_feed.<ccy>` | 840 | 221,751 | 1.3 msg, 0.35 KB |
| subscribe acknowledgement | 1 | 4,412 | once |
| **total** | 31,975 | 17,317,450 | **50.8 msg, 27.5 KB** |

- **The ticker is sent every second whether or not anything changed**: 0.988
  messages a second per option, 549 bytes each. It is not event-driven.
- **2.26 GiB a day raw** for a full set of 50. Hyperliquid's `bbo` was
  567 MiB a day for six instruments (2026-09-21), so a full set here is four
  times that before compression. The compressed figure is not measured.
- Each ticker normalises to three events, so 50 options are about 150 events
  a second on the bus, against the ~300 the programme estimated for 50
  Hyperliquid tickers without trades.
- The planning for this change expected the volume to be "well under
  Hyperliquid's `bbo`". **It is not.** `1000` is the slowest interval the
  venue offers.
- An index is sent every three seconds per currency.

**Keepalive and lifetime.**

- The server pinged every **30 s**, twenty times in 630 s. Its documentation
  says about every 180 s.
- The venue did not close the socket in 630 s; this side closed it. **No
  lifetime is known**, so the adapter rotates ahead of none.
- A text `ping` is answered with a text `pong`.

**How the venue answers a subscription it cannot serve.** One socket each,
twelve seconds, beside a live option:

| subscribed to | acknowledgement | then |
|---|---|---|
| an option that expired that morning (`BTC-20261124-75000-P`) | `"ok"` | nothing, ever |
| a name it has never listed (`BTC-20261225-61234-P`) | `"ok"` | nothing, ever |
| something that is not a name (`NOPE`) | `"ok"` | nothing, ever |

The live option beside each delivered twelve tickers in twelve seconds. **It
does not close the connection**, as Hyperliquid does for an unlisted coin, and
it does not refuse — so a mistyped name is captured as silence unless it is
caught before subscribing. The reference check at boot is what catches it.

**Reference data, `public/get_instrument`.**

- One option of each of the 18 underlyings: every `option_details.index` is
  `<CCY>-USD` (ADA, ANT, BTC, CC, DRV, ETH, HYPE, LIT, NVDA, PUMP, SOL, US100,
  US500, VVV, WTI, XAUT, XRP, ZEC). The index ticker is composed on that
  basis, and the boot refuses an option whose index is anything else.
- **The hour of expiry is not in the name.** Under names of one shape:
  crypto and gold options expire at 08:00 UTC, NVDA, US100 and US500 at 21:00,
  WTI at 19:30. `option_details.expiry` (seconds) is the only source.
- An expired option is still answered for, with `is_active: false` and a
  `settlement_price`.
- A name the venue does not know is **HTTP 200** with
  `{"error":{"code":12001,"message":"Instrument not found"}}`, for a name of
  the right shape and for one of none.
- The venue's clock and this machine's differed by 126 ms.

**Not measured:** the compressed size on disk, a socket held for hours, and
the request limit under load (the documentation states 25 requests per five
seconds without a credential; a live read of the remaining budget suggested
about four times that, and the adapter declares the documented one).

## Derive, captured — 2026-11-24

`galata-datawatch derive-xyz`, built with `--features derive-xyz`, against
mainnet from a local configuration: five live options on three underlyings
(`BTC-20261225-60000-P`, `BTC-20270129-75000-C`, `BTC-20261204-60000-P`,
`ETH-20261225-2000-C`, `SOL-20261211-65-P`) and one that had expired that
morning (`BTC-20261124-75000-P`), no `[broker]` block. One session, 1,020 s,
stopped by SIGTERM; then `galata-tape-rebuild derive-xyz 2026-11-24` and
`galata-watch`.

```text
  6,093 payloads -> 16,192 rows in 4 segments, 0 unparsed

  quotes           1,010 rows per option, over 1,020 s
  marks            1,010 rows per option; 340 or 341 per index (BTC-USD, ETH-USD, SOL-USD)
  option_pricing   1,010 rows per option
  instruments      4 rows per live option (the boot and three refreshes), all active;
                   1 row for the expired one, inactive
  gaps             none
  galata-watch     "nothing to report", exit 0
```

- **The expired option was never subscribed.** The boot's reference answer
  retired it before the first subscribe: `subs_declared` was 8 (five options
  and three indexes), `subs_held` 8, `subs_refused` 0, and the status file
  listed it under `left` with the reason `expired` for the whole run.
- **The reference refresh ran on its interval**, three times in seventeen
  minutes, asking about the five live options and not the one that had left.
- **The archive was 2.1 MB for 1,020 s**, in the two-second segments capture
  writes before compaction: about 178 MB a day for five options, so roughly
  1.7 GiB a day for a full set of 50 **before compaction**. The compacted size
  is not measured; a segment of two seconds is mostly its own footer.
- No log line above `INFO` in the run.

**The starts that are refused**, each exiting 1 before any connection and
writing no record:

| the configuration | the refusal names |
|---|---|
| a name the venue never listed | the name, and the form a name takes |
| 51 options | 51, and the cap of 50 |
| `series = ["quotes", "trades"]` | the series `trades` |
| `BTC-PERP` as an instrument | the name, and the form a name takes |
| two options, both expired | each option and the day it expired |

A second run on the build as committed (377 s, the same set) wrote 2,257
payloads to 5,990 rows with 0 unparsed and one reference refresh.

**Not exercised live:** an option expiring *while* capture ran (the loop's
tests cover it on a test clock; none of the six expired inside a run), and a
lost connection.

## Derive's perpetuals and its order book — 2026-11-24 and 2026-11-25

For `add-derive-perp-capture`. No credential.

**Which exist.** `public/get_all_instruments` lists 21 active perpetuals, each
named `<CCY>-PERP`. **Every one of the 18 underlyings with options has one**;
BNB, DOGE and LINK have a perpetual and no options.

**The ticker**, `ticker_slim.BTC-PERP.1000`, 40 s: one message a second, 431
bytes, the option ticker's shape with `option_pricing` null and `f`, the
funding rate, a string (`"0.000012500"`). About 36 MiB a day raw each.

**The order book**, `orderbook.<name>.<group>.<depth>`, 40 s on one socket:

| channel | messages a second | bytes each | bytes a second |
|---|---|---|---|
| `orderbook.BTC-PERP.1.10` | 3.4 | 589 | 2,018 |
| `orderbook.BTC-PERP.1.20` | 3.6 | 1,000 | 3,603 |
| `orderbook.ETH-PERP.10.10` | 4.0 | 559 | 2,209 |

Every message is a whole snapshot, `[price, amount]` pairs a side with a
`publish_id`, not a difference. Ten levels of one perpetual are 174 MiB a day
raw, five times its ticker. **It is not captured**: the one planned reader
wants the book at the moment it is asked, and asks the venue then.

`public/get_instrument` for a perpetual has `option_details` null and
`perp_details` with the index (`BTC-USD`) and the hourly funding bounds.

**Captured, 2026-11-25.** The same five options and one expired as the run
above, on the build with the perpetuals, 396 s, no broker:

```text
  3,527 payloads -> 9,758 rows in 5 segments, 0 unparsed

  subs_declared 11, subs_held 11: five options, three indexes, three perpetuals
  quotes, marks, funding   390 rows each for BTC-PERP, ETH-PERP, SOL-PERP
  option_pricing           none for a perpetual; 389 or 390 per option
  instruments              2 rows per perpetual (the boot and one refresh):
                           perp, active, no strike, no expiry, no right
  funding rate             0.0000125 (BTC, ETH), -0.00001332 (SOL), as printed
  galata-watch             "nothing to report"
```

**Not exercised live:** an underlying whose perpetual the venue does not list.
All eighteen have one, so the path is covered by tests only.

## The bus's window, full — 2026-11-26

`add-bus-replay-window`, task 6.4. The broker and capture in their containers
on the images built from `3f025e2`; the window kept since 2026-11-25 21:06:22,
measured at 03:33, with two hours of nine instruments in it. **No identity was
added and no password read:** the store was copied out of the running broker
(`tar` through `container exec`, 1.5 s, nothing stopped) and served by a
scratch `nats-server` 2.15.3 on this Mac's loopback, with no authorization,
and replayed whole from there. Memory is `container stats` and the guest's
own `/proc`.

```text
MARKETS, 01:33:34 -> 03:33:08
    messages                     565,101       78.8 a second, 36 subjects
    bytes, as the stream counts  185.8 MB      329 a message: envelope, subject, record
    on the volume                183 MiB
    envelope                     268 B mean, 272 median, 302 p99, 305 at most
      Quote   404,928   272 B        Mark    63,111   273 B
      Funding  63,111   219 B        Candle  33,617   299 B
STATUS                           1 message, 6,195 B
ACCOUNTS                         empty: no ledger publishes yet

the broker's container, window full
    in use (container stats)     329 MiB of 1 GiB
      nats-server                67 MiB resident, 78 MiB at most (54 MiB anonymous)
      the guest's file cache     273 MiB, given back when wanted
    the copy, replayed whole     the scratch server's resident memory 92.4 -> 92.9 MB
capture's container              246 MiB of 2 GiB
```

**Fifty instruments, from nine.** 78.8 a second is 8.8 an instrument; fifty
at that rate is 438 a second, 3.15 million messages in two hours, **1.04 GB**
at 329 bytes. Twice that is 1.93 GiB: the 2 GiB cap set before the
measurement stands, and the file store's 4 GB still exceeds it. (The design
assumed 300 a second at fifty and a 300-byte envelope; scaling the measured
rate per instrument is the larger figure, so the cap holds for either.)

**The memory limit stays at 1G.** The server itself is under 80 MiB with the
window full, and a whole replay did not move it; the rest of what
`container stats` counts is the guest's cache of the store. Fifty
instruments' window is about five times the bytes, which 1G holds the newest
part of in cache and the server's own memory with room. The containers'
total is unchanged: 18G, and 30G with the builder, against 64 GiB.

**`galata-bus`'s helper stays a zombie.** Once it has applied the table it
exits, and its parent is `nats-server`, which `exec` made PID 1 in the
container and which does not reap it: one process entry, no memory, until the
broker stops.

## The broker stopped for four minutes, capture publishing — 2026-11-26

`add-bus-replay-window`, task 6.5, with the maintainer's go-ahead. The store
copied (P) just before the stop; the agent booted out, held down for 240 s
— longer than capture's queue of 8,192 holds at 79 a second, about 104 s —
and bootstrapped, so launchd started it; the store copied again (B) 90 s
after. Both copies replayed from scratch servers as above, and compared with
capture's archive.

```text
03:36:02.6  bootout              unloaded in 0.13 s; the container gone
            capture              "disconnected"; then "timed out" every 5 s, later 9 s
03:38:27.3  capture              "the sink is refusing events": 145 s held, by the
                                 client's buffer and the queue
03:40:02.1  bootstrap            launchd started it
03:40:02.7  nats-server          restored MARKETS, 544,366 messages, in 10 ms
03:40:03.0  galata-bus           stream applied: MARKETS 544,361 messages, 178,976,326 bytes;
                                 ACCOUNTS 0; STATUS 1
03:40:06.1  capture              connected, 3.4 s after the server (its backoff);
                                 "declared on the bus what it did not carry"
                                 03:38:27.257 -> 03:40:06.046, pairs=27
```

```text
the window kept what it held     534,417 of copy P's messages still in range are in B,
                                 unchanged; 70 older ones aged out between the copies;
                                 B's oldest is from 01:42, not the restart
the declarations                 27, one span: 9 instruments x 3 series, each on the
                                 instrument's `.gaps` subject; cause "unpublished",
                                 told apart from a record gap by it
the holes                        every one of the 36 data subjects is silent across
                                 the span (BTC quotes 03:38:27.256 -> 03:40:06.167);
                                 `.marks` is covered by the funding series' declaration,
                                 whose payload it comes from
against the archive              03:26:00 -> 03:41:30, 57,746 market payloads
    not in the window            6,196 (quotes 5,010, funding 882, candles 304)
    inside the declared span     6,196, receipts 03:38:27.256 -> 03:40:06.046: the span's
                                 own ends
    outside it, or before the stop   0
archived while it was down       14,847; 8,895 of them reached the window late, from the
                                 client's buffer and the queue
```

**The declarations are stored ahead of the backlog.** Each instrument's three
declarations were stored at 03:40:05.961, before 8,081 envelopes received
03:36:30.4 to 03:38:27.256, which the queue then drained; the client's own
buffer, received 03:36:02.6 to 03:36:30.4, went first. Nothing received after
the span precedes them. A consumer replaying in stream order meets the
declaration, then older data, then the data after the span: the span is
named exactly, but the declaration is not where the hole is. It is sent as
soon as one publish succeeds again (design D7 as first built), while the
queue still holds what was received before the span. It is now sent just
before the first event received after the span (task 4.3), and the stop is
repeated on that build (task 6.6).

**Seen beside it.**

- Capture's "the sink is refusing events" and "taking events again" alternate
  while the broker is down, a pair every 20 s, and ten pairs in 0.4 s as it
  came back: the queue gains a few places and loses them again.
- The broker's clock ran at least 0.17 s behind capture's on that start:
  each container is a VM with its own. The declarations were stored at
  03:40:05.961 by the broker's clock, after capture's 03:40:06.046 by its own.
- The broker's container came back at 118 MiB and was at 310 MiB 90 s later,
  the guest's cache filling again.

## The broker stopped again, on the build that declares where the hole is — 2026-11-26

`add-bus-replay-window`, task 6.6, with the maintainer's go-ahead: capture
reinstalled on the image built from `483da42` (task 4.3), the broker still on
`3f025e2`'s, whose `galata-bus` did not change; then 6.5's stop, by the same
script, and the same comparison. **Capture had started 12 s before the stop**,
so its start-up walks and history pages ran through the outage: a harder
case than the first, since a page of history is hundreds of candles at once.

```text
07:14:58    capture reinstalled      published the window it was not covering: a downtime
                                     gap for each of its 27 pairs
07:15:09.9  bootout                  unloaded in 0.13 s; the container gone
07:15:39    capture                  its start-up walks; then queued history as fills, and
                                     published the time the stream was not yet asked (9)
07:16:03.5  capture                  "the sink is refusing events": 53 s held, the queue
                                     filled by pages of history
07:19:10.5  bootstrap                launchd started it
07:19:11.9  galata-bus               stream applied: MARKETS 537,080 messages, 176,586,738 bytes
07:19:13.5  capture                  connected, 3 s after the server; declared
                                     07:16:02.724 -> 07:19:13.461, pairs=27
```

```text
the window kept what it held     529,320 of copy P's 529,320 messages in range are in B,
                                 unchanged; 75 aged out between the copies; B's oldest
                                 is from 05:21
the declarations                 27, one span of 190.7 s, cause "unpublished"; beside them on
                                 each `.gaps` subject, capture's own downtime gaps from its
                                 restart, told apart by their cause
where a consumer meets them      each instrument's three stored together, between the last
                                 message before the hole and the first after it (BTC:
                                 received 07:16:03.437, then 07:19:13.625)
    after them, received before the span       0      (8,081 on the first build)
    before them, received after it             0
    between one instrument's declarations      0
the holes                        35 of 36 data subjects silent from within 5 s of the span's
                                 start to its end or later; the other, GOLD's candles, quiet
                                 from 07:15:50.7, as its candles are (up to 30 s apart in the
                                 five minutes before)
against the archive              07:10:00 -> 07:20:38, 37,105 market payloads carrying events
    not in the window            12,510 (quotes 9,895, funding 1,674, candles 941)
    inside the declared span     12,510
    outside it, or before the stop   0
    set aside                    9 funding pages from capture's start-up walk, each `[]`:
                                 asked a minute of hourly funding, they carry no event. The
                                 only `fundingHistory` payloads archived that day
archived while it was down       13,503; 1,174 of them reached the window late
```

**The span starts 0.7 s before the first payload missing whole.** A page of
ETH's hourly candles, received at 07:16:02.724, was cut by the queue filling:
some of its candles reached the window and the rest were dropped. Compared by
payload, it reads as present; the declaration names it, by its receipt time.

The broker's container came back at 132 MiB and was at 326 MiB 90 s later, as
on the first stop.

## Reference data in one format, on the deployment — 2026-11-26

`normalise-instrument-reference`, tasks 5.2 to 5.4, with the maintainer's
go-ahead. Capture and the flows lane reinstalled at 09:10 on the images
built from `d686340`; the lane's hourly projection runs the new
`galata-tape-rebuild`, so the `meta` payloads are not unparsed by an older one.

**What `meta` states, recorded before writing the adapter** (the venue's
public `meta` for the main dex and `xyz`, and `spotMeta`): each coin's
`szDecimals`, `maxLeverage` and `marginTableId`; `onlyIsolated` and
`isDelisted` only where true (`xyz:URANIUM` has both; `MATIC` is delisted on
the main dex); and the dex's collateral as an index, `collateralToken: 0` on
both, which `spotMeta` names `USDC`. The replies are the adapter's test
fixtures.

```text
09:10:36  capture's start   the universe check's two answers archived; nine rows
09:15:37  the first refresh  main dex, three rows
09:15:38                     xyz, six rows

ticker  venue symbol  dex  tick     figures  lot      min notional  leverage  index
BTC     BTC           -    0.1      5        0.00001  10            40        0
ETH     ETH           -    0.01     5        0.0001   10            25        1
HYPE    HYPE          -    0.0001   5        0.01     10            10        159
XYZ100  xyz:XYZ100    xyz  0.01     5        0.0001   10            30        0
NVDA    xyz:NVDA      xyz  0.001    5        0.001    10            10        2
GOLD    xyz:GOLD      xyz  0.01     5        0.0001   10            25        3
SILVER  xyz:SILVER    xyz  0.0001   5        0.01     10            25        26
CL      xyz:CL        xyz  0.001    5        0.001    10            20        29
ANT     xyz:ANT       xyz  0.0001   5        0.01     10            10        138
        all: perp, quoted in USDC, continuous, active, not isolated-only
```

**The documented rule, against a day of the record.** The five figures and
the decimal places are the venue's documentation, served nowhere, so every
captured quote of 2026-11-25 was checked against each instrument's row:

```text
ticker   quotes    prices off the rule  sizes off the lot  at the five-figure cap  on the grid's last place
ANT      353,842   0 of 707,684         0 of 707,684       621,298                 0
BTC      464,514   0 of 929,028         0 of 929,028       0 (whole numbers)       0
CL       209,616   0 of 419,232         0 of 419,232       370,699                 370,699
ETH      445,419   0 of 890,838         0 of 890,838       797,095                 0
GOLD     251,795   0 of 503,590         0 of 503,590       448,860                 0
HYPE     389,268   0 of 778,536         0 of 778,536       696,073                 0
NVDA     377,787   0 of 755,574         0 of 755,574       677,972                 0
SILVER   332,101   0 of 664,202         0 of 664,202       592,570                 0
XYZ100   366,983   0 of 733,966         0 of 733,966       0 (whole numbers)       0
all      3,191,325 0 of 6,382,650       0 of 6,382,650
```

The check is not vacuous: for seven of the nine, 81 to 90% of prices sit
exactly at five significant figures and are not whole, so a cap of four
would have refused 4.2 million of them; CL's prices use the grid's last
decimal place, so a coarser grid would have refused 370,699. BTC and XYZ100
trade at whole-number prices, which the rule accepts whatever their figures.

**In the tape after the next projection.** The lane's 09:40 run, the first
on the new image, took 30.83 s (29.28 s an hour before) and wrote the tape's
first `instruments` partition, `date=2026-11-26`: six rows for each of the
nine, one per read from 09:10 to 09:35, each with its venue symbol and dex.
No payload was unparsed: the tape has no `unparsed` dataset.

## galata-markets on the deployment — 2026-11-26

`add-galata-markets`, tasks 6.3 to 6.5, with the maintainer's go-ahead. The
`markets` password and the three clients' tokens set in both vault sections
(printed nowhere) and in `var/broker.env`; the tokens re-minted, `markets`'
the first; the broker restarted at 11:01:38 on the authorization file that
names `markets`, back in 2 s with MARKETS' 554,917 messages and STATUS kept,
capture reconnected 2 s later. `required-secrets.sh --missing` passes for
both sections. The image built from `e194e74` in 77 s; installed at 11:04:59,
connected to the bus as `markets` at once. **Port 8780, not 8790**: on
installing, 8790 was found to be galata-watcher's API, here on loopback and
on the NAS's address — and galata-watcher is one of this service's clients.

From another process on the Mac, over the tailnet address, as the `operator`
client: `/health` 200 with no token; `/v1/venues` 401 with none; loopback
refused (published on the tailnet address only). The venue's health from
STATUS: connected, current. The container wrote nothing to disk
(`blockWriteBytes` 0): the archive and the tape are mounted read-only.

```text
read                                      time      answer       container
a day of BTC quotes, 2026-11-25           0.46 s    66.6 MB      176 MiB    464,514 rows: the
                                                                            count this file
                                                                            records for that day
the 24 h of BTC quotes to now             0.76 s    111 MB                  772,905 rows
a year of BTC 1h bars                     4.54 s    738 KB       175 MiB    5,230 bars
a month of BTC 5m bars                    2.11 s    437 KB       169 MiB    3,079 bars
funding, the venue, 192 h                 1.20 s    167 MB       536 MiB    1,900,828 rows: the
                                                                            largest the limits allow
funding, the venue, 31 days: refused      0.29 s    88 B         350 MiB    2,513,139 rows, the
                                                                            limit named
ten live clients, nine instruments,       60 s      59 events/s  115 MiB    1.0% of a core; none
  every dataset                                       each                  behind; ids distinct
```

The container's memory is the cgroup's, page cache of the read-only mounts
included: 28 MiB on starting, 176 after the first reads, 115 a few minutes
later with nothing asked. **The limits are kept** (design D3, D6, D7) and the
`markets 2 2G` line with them: three of the largest answers at once fit.

**The bars, as the tape holds them.** The year of 1h bars names
2025-11-26 → 2026-04-22 13:00 unsourced (3,541 h) and has no bars there;
5,057 are the venue's own hourly candles and 173, from 2026-11-13 on, are
built from 1m candles where an hour's sixty were held. The last, 10:00, is
incomplete: 41 of 60 source minutes, the tape being projected at :40. The
month of 5m bars is all from 1m, with 32 unsourced spans (498 h; the longest
2026-10-26 → 11-13 09:55, before 1m candles were captured, and
11-19 19:30 → 11-21 23:30). 937 of its 3,079 bars are not final: a streamed
1m candle is final only when an update arrives at or after its close, and
for about a third of the minutes the venue's last update came before it.
Funding is windowed by its venue time, which Hyperliquid's moves in steps,
so 204 h and 216 h hold the same 2,468,432 rows.

**The broker stopped for 240 s, a client following BTC after a history
read's bound — first run, 11:11:12 → 11:15:12.** The client read the 24 h
of BTC quotes, took the answer's bound, and followed `after` it. Capture's
queue held the first 2 min 37 s and published them on reconnecting; the rest,
11:13:49.654 → 11:15:16.282, it declared unpublished for its 27 pairs.

```text
history + live, against the archive       801,697 BTC quotes received in the period
    each once                             800,935
    missing                               762: 3 at the start (below), 759 the whole
                                          declared span
    twice / at or below the bound /       0 / 0 / 0 / 0
    in both answers / not archived
fills, declarations reaching the client   0, 0
```

**Every declaration was lost to a client started after a bound.** Capture
publishes a declaration with no record sequence (`Envelope::new` gives it
`seq` 0), and the live stream dropped any envelope at or below the bound
before asking whether it was a declaration: no fill, and nothing to say the
span was missing. The fill tests had started their clients from a moment or
by resuming, never after a bound. Fixed in `3596281`: a declaration is
judged first, and the bound applies to what fills it, so nothing the tape
held is sent twice; two tests start after a bound, and wait out their 5 s on
the previous code. Reinstalled at 11:30:07.

**Second run, on `3596281`, 11:31:54 → 11:35:54.**

```text
history + live, against the archive       799,674 BTC quotes received in the period
    each once                             799,671
    missing                               3, at the start (below)
    twice / at or below the bound /       0 / 0 / 0 / 0
    in both answers / not archived
live events out of order                  0
fills                                     1,174, in two fills; no declaration reached
                                          the client
    the first run's span                  759 quotes, still in the window: sent as
                                          the client caught up, 299 s before the stop
    this run's span                       11:34:49.494 -> 11:35:58.035 (68.5 s),
                                          declared at 11:35:58.086: 415 quotes, the
                                          first 2.20 s after the declaration, all in
                                          8 ms, the last carrying its id
    from 5 s before the stop to 60 s      1,524 as live events (capture's queue,
      after the start                     published late), 415 as fills
the span, every instrument                3,468 payloads archived (quotes 2,580,
                                          funding 612, candles 244)
galata-markets                            183-185 MiB, 0.3% of a core, in the minute
                                          after the broker's start
```

**The three missing at the start are not missing.** Each run's three were
received in the first quarter-second of the asked window, with venue times
before its start; a history read is windowed by venue time, the comparison
by receipt time. Asked from five seconds earlier, the tape returns all six.

## A second device, and an ACL on a published port — 2026-11-26

`containerise-host-services` task 3.5, what its Risks left untested: whether
a device elsewhere on the tailnet reaches a port the container tool
publishes on the Mac's tailnet address, and whether a tailnet ACL filters
such a port. A throwaway broker, so that the deployment's was never in
question: `nats:2.15.3` in a container (1 CPU, 256M), published on this
Mac's tailnet address at 4299, one identity with a stand-in password, up
from 13:09:45 to 13:47. The second device is another Mac on the tailnet,
where the maintainer ran the probe: `nc` sending CONNECT and PING to 4299,
and asking the deployment's broker at 4222 for its greeting only, with no
login. The exit shown is `nc`'s own.

```text
from this Mac, at the tailnet name    right password         INFO, PONG
                                      wrong password         -ERR 'Authorization Violation'
                                      loopback, local addr   no answer, no answer

from the second device                4299, the throwaway    4222, the broker
  the policy as it was: allow all     logged in: PONG        greeting
  every port but TCP 4299             refused: nc exit 1     greeting, nc exit 0
  allow all again                     logged in: +OK, PONG   greeting, nc exit 0
```

The policy in the middle row, one grant in place of the allow-all one,
reached this Mac by 13:37:24 and was replaced by the original by 13:45:46:

```text
{"src": ["*"], "dst": ["*"], "ip": ["tcp:1-4298", "tcp:4300-65535", "udp:*", "icmp:*"]}
```

**An ACL filters a published port, port by port.** The refusal is made on
this Mac: the filter its Tailscale received went from one rule for every
port to TCP 1-4298 and 4300-65535, and back, and the second device's result
followed it. The same device, against the same address, was refused at 4299
and greeted at 4222, both ports published by the container tool. So the ACLs
the design calls for can be written per port, and the broker's credentials
stay the control inside what they allow.

**Whether a policy has reached the Mac is read on the Mac.** A first edit
left the file's allow-all grant in place: the second device was still
admitted, and this Mac's filter (`PacketFilter` in `tailscale debug
netmap`) still opened every port. Read the filter before reading a probe's
result, a refusal or its absence.

**The scenario.** "A right credential from another machine" is met on the
throwaway broker, which is published as the broker is: a process on another
tailnet machine with a valid identity and password was admitted. Its one
identity holds no grants, so admission with the deployment's identities'
grants from another machine is not seen; that needs one of the broker's
passwords typed on a second device.

## What Hyperliquid states of an account's spot and borrowing — 2026-11-26

`add-hyperliquid-portfolio-margin-state` task 1.1. Mainnet `info`,
unauthenticated, paced by weight to about 400 a minute beside capture.
Three accounts: the operator's master, its address read from
galata-watcher's settings and passed only into request bodies; and two
public ones taken from the participants of `recentTrades`, one in each
mode wanted. No address is recorded, and the operator's balances are not
either: its figures below are shapes and modes only.

```text
                                     the master       public, PM        public, unified
userAbstraction                      portfolioMargin  portfolioMargin   unifiedAccount
spot balances                        1                8                 2
  with spotHold, ltv, supplied       1 (USDC)         3 (USDC, HYPE,    0
                                                        USDT0)
portfolioMarginEnabled               true             true              absent
portfolioMarginRatio                 stated           "0.0229134385"    absent
tokenToPortfolioBorrowRatio          1 token          2 tokens          absent
tokenToPortfolioSupplyRatio          none             1 (HYPE           absent
                                                        "0.0103768652")
tokenToAvailableAfterMaintenance     5 tokens         5 tokens          stated
borrowLend tokenToState              1 (USDC          3 (USDC, HYPE,    none
                                       supplied)        USDT0 supplied)
health / healthFactor                healthy / null   healthy / null    healthy / null
```

**The master is in portfolio margin.** On 2026-09-25 it was
`unifiedAccount` and flat; today `userAbstraction` answers
`portfolioMargin`.

**The spot answer says more than its documentation.** The documented
answer is `balances[]` of `{coin, token, hold, total, entryNtl}`. Under
portfolio margin it also holds `portfolioMarginEnabled`,
`portfolioMarginRatio` and three lists of `[tokenIndex, decimal]`:
`tokenToPortfolioBorrowRatio`, `tokenToPortfolioSupplyRatio` and
`tokenToAvailableAfterMaintenance`. A unified account's holds the last
list alone. **The venue states the portfolio-margin ratio**, which the
margin optimiser's design had taken to be computed only.

**A collateral token's balance carries three more fields**: `spotHold`,
`ltv` and `supplied`, on USDC, HYPE and USDT0 and on no other coin. Under
portfolio margin `hold` can be negative: the public account's USDC read
`total 185390.10278742`, `hold -366701.7986019201`, `spotHold
44280.81087107`, `supplied 141087.89598842`.

**`borrowLendUserState` answers as documented**:
`tokenToState: [[index, {borrow: {basis, value}, supply: {basis,
value}}]]`, `health` and `healthFactor`. The health factor was `null` on
all three, which the ledger records as absent. A unified account with
nothing lent answers an empty `tokenToState`.

**Every token index is named by `spotMeta`** (521 tokens): none of the
indices in `tokenToState` or the three lists went unnamed.

**Weight**: the three accounts' `userAbstraction`, spot and borrow reads,
`spotMeta` and the search through recent trades cost 424 and about 200
more for the unified sample.

## The ledger reading balances, natively — 2026-11-26

`add-hyperliquid-portfolio-margin-state` task 5.1, on `4ad4ccb`. The release
`galata-ledger hyperliquid`, natively, each run into a scratch root with a
throwaway fingerprint key, at the deployment's cadences (`snapshot_secs =
300`, `discover_secs = 600`, `events_secs = 300`, `ledger_share = 0.25`) and
on the main dex and `xyz`. The operator's master, alias `acct`, for an hour
(14:50:29 to 15:50:29 UTC); beside it for ten minutes a public
portfolio-margin account taken from `recentTrades`, alias `pm`. No address is
recorded, and of the master only counts.

```text
                                        acct, an hour         pm, ten minutes
mode                                    portfolioMargin       portfolioMargin
snapshot passes                         12                    1
  clearinghouseState (two dexes)        24                    2
  spotClearinghouseState                12                    1
  borrowLendUserState                   12                    1
  a pass with neither answer nor gap    0                     0
gaps                                    0                     0
history pages (fills, funding, updates) 12, 14, 12            14, 6, 1
discovery runs                          6                     1
weight a minute                         25.3                  50.1, a catch-up
  declared for the set                  23.2                  23.2
  the share allows                      300                   300
projected rows per read                 balances 1, portfolio_margin 1, token_margin 5,
                                        borrow_lend 1, lend_health 1, margin 1 per dex
peak memory (RSS)                       24 MiB                59 MiB
cpu time                                0.50 s in the hour    0.31 s
```

**Every pass read both, and the record says what was stated.** On both
accounts the newest projected read is the last spot answer's, and its
figures are the answer's digit for digit, the venue's portfolio-margin ratio
included (the public account's `0.2405425503`, a hold of `93477.86691466`).
A read is told from the next by its receipt, so twelve reads that stated the
same balance are twelve rows.

**The declared cost is the spent cost.** 23.2 a minute declared for one
account on two dexes (0.8 snapshots, 4.4 spot and borrow, 4 discovery and
mode, 12 history, 2 `spotMeta`); 25.3 spent over the hour, the difference
being the start's role (60) and its first discovery. Eight percent of the
ledger's share.

**A long history delays the first snapshots.** The public account has a
trading history the operator's does not: its run spent most of its ten
minutes walking 14 pages of fills, paced within the share, and took one
snapshot pass where two were due. The loop walks history and takes
snapshots in turn, as it did before this change, so a catch-up postpones
snapshots rather than gapping them. The operator's account walked its
history in the first minute and missed no pass.

## The ledger in its container — 2026-11-26

`add-hyperliquid-portfolio-margin-state` tasks 6.4 to 6.6. `ledger:hyperliquid`
installed at 15:51 UTC from `galata-datawatch:latest`, built from `4ad4ccb`, at
1 CPU and 512M (5.1's figures): the operator's master, alias `acct`, on the
main dex and `xyz`, at `snapshot_secs = 300`, its address and a new
fingerprint key read from the vault by the `ledger-hyperliquid` token.

```text
--status                     running, tree 4ad4ccb, 1 CPUs, 512M; token to 2027-11-26
published ports              none
mounts                       /app/var/ledger, /app/var/status, /app/var/ledger-tape (rw);
                             its configuration (ro); nothing else of var/
environment, by name         GALATA_CONFIG, PATH, NO_COLOR: no secret
the roots, seen inside       700 /app/var/ledger, 700 /app/var/ledger-tape
```

**A record others can read is refused, in a container too.** At 15:52:27 the
record was made `750` and the service restarted through launchd: the running
ledger stopped cleanly ("asked to terminate; stopping cleanly"), and every
start after it was refused with *"the ledger root var/ledger has mode 750. Its
raw answers carry sub-account addresses, so it must be readable by its owner
only: chmod 700"*, exit 1, launchd scheduling the next attempt. Restored to
`700` at 15:53:03, it started on the next attempt (15:53:15) and recorded
again. `host-service-containers`' scenario "The ledger's record is not
owner-only", left unseen by `containerise-host-services`, is met.

**An hour in its container** (15:51:44 to 16:54:15), read from the
deployment's own record and projection:

```text
snapshot passes                  14, the start after the refusal test included
  clearinghouseState             28 (two dexes)
  spotClearinghouseState         14
  borrowLendUserState            14
gaps                             0
history pages                    13 fills, 15 funding, 13 updates; 8 discovery runs
weight a minute                  27.5, against 300 the share allows
projected reads                  balances 14, portfolio_margin 14 (token_margin 5 a read),
                                 borrow_lend 14, lend_health 14
the newest read                  the last spot answer's, the venue's ratio equal to it
the container                    30 MiB, 0.36 s of cpu; nothing logged at WARN or above
```

The restart the refusal test made is the record's only interruption, and no
gap stands for it: the ledger asks at each start, and the next snapshot was
taken on the cadence.

## What Derive answers the owner's session key — 2026-11-27

`add-derive-account-ledger` tasks 3.2 and 3.3. A throwaway probe, not
committed, over mainnet REST (`https://api.derive.xyz/v3`): each request
once, 400 ms apart, signed by the ledger's session key from the vault, with
the wallet passed only into headers and bodies. No wallet, subaccount
identifier, key or amount is recorded.

**The key.** The owner made it in Derive's interface (design D3), labelled
`read-only`, for 90 days, with no IP whitelist, on the owner's three
subaccounts. When the reads ran it held `trade:all` and `vault:all`, and the
off-chain `account_info`. The owner kept `vault:all`, which design D4
refuses; the probe was told to read anyway. Whether a key with no scope may
read was not measured: the requests made earlier that day with every scope
off named the wrong wallet (below).

**The wallet is the Derive wallet, not the address the owner signs in
with.** Naming the sign-in address, every signed request got a bare `403
Forbidden` page from Derive's gateway, 147 bytes of HTML and no JSON error.
`public/get_wallets_from_session_key`, unsigned, named the wallet the key is
registered to; with it, every request was answered. A key Derive does not
hold answers error 14026, "Session key not found", there.

```text
request                          answered   the answer
private/session_keys {wallet}    200        public_session_keys[]: public_session_key, label,
                                            protocol_scopes[], offchain_scopes[], expiry_sec,
                                            registered_sec, ip_whitelist[], subaccount_ids[];
                                            two keys on the wallet
private/get_subaccounts          200        subaccount_ids[] (3), wallet
  {wallet}
private/get_all_portfolios       200        one portfolio a subaccount (3)
  {wallet}
private/get_margin               200        subaccount_id, is_valid_trade, pre_ and post_
  {subaccount_id}, nothing                  initial_margin and maintenance_margin
  simulated
```

**A portfolio** states `subaccount_id`, `label`, `margin_type`, `manager_id`,
`risk_universe_id`, `currency[]`, `subaccount_value`, `initial_margin`,
`maintenance_margin`, `open_orders_margin`, `projected_margin_change`,
`mm_credits`, `is_under_liquidation`, `failed_to_fetch`, the positions' and
the collaterals' `_value`, `_initial_margin` and `_maintenance_margin`, and
`positions[]`, `collaterals[]`, `open_orders[]` and `vault_deposit_holds[]`.
Decimals are strings; the identifiers are numbers.

- **A position**: `instrument_type`, `instrument_name`, `amount`,
  `average_price` (and `_excl_fees`), `mark_price`, `index_price`,
  `mark_value`, `amount_step`, `creation_timestamp`, `cumulative_funding`,
  `pending_funding`, `net_settlements`, `initial_margin`,
  `maintenance_margin`, `open_orders_margin`, `realized_pnl` and
  `unrealized_pnl` (each also `_excl_fees`), `total_fees`, `delta`, `gamma`,
  `vega`, `theta`, `leverage` (null on the option) and `liquidation_price`.
- **A collateral**: `asset_type`, `asset_name`, `currency`, `amount`,
  `average_price` (and `_excl_fees`), `mark_price`, `mark_value`,
  `amount_step`, `creation_timestamp`, `cumulative_interest`,
  `pending_interest`, `initial_margin`, `maintenance_margin`,
  `open_orders_margin`, the same profit and fee figures as a position,
  `delta` and `delta_currency`.
- **An open order** is the order as signed: its `signature`, `signer` and
  `nonce` are in the portfolio answer.

Every field design D5 names is stated. The margin types were `SM` on one
subaccount and `PM2` on two; one `PM2` subaccount held one option, one
collateral and one open order, and the other two were flat.

**3.3: the portfolio's margin figures are net.** On the `PM2` subaccount
holding the option, asked as it stood, about a second apart:

```text
                                               initial     maintenance
the portfolio's figure                         positive    positive
get_margin's pre_ figure                       positive    positive
  the two, relative difference                 0.01 %      0.01 %
get_margin's post_ against its pre_            0.00 %      0.00 %
the collaterals' figure                        positive    positive
the positions' figure                          negative    negative
  the portfolio's against their sum            0.00 %      0.00 %
get_margin's pre_ against value less the
  portfolio's figure                           41 %        58 %
```

The portfolio's margin is the collaterals' contribution, positive, plus the
positions', negative: what is left once the requirement is met, as
`get_margin`'s `pre_` figure is. The 0.01 % between them is the option's
mark moving between the two requests. A flat subaccount states 0 for both.
So a positive figure is headroom, not a requirement to subtract from the
subaccount's value.

**The portfolio answer holds signed orders.** The ledger's record is
owner-only already; 3.4's fixtures replace each signature, signer and nonce
with a stand-in.

## The Derive ledger, natively — 2026-11-27

`add-derive-account-ledger` task 5.1, on the working tree after its group 4
(over `e6e816d`, uncommitted). The release `galata-ledger derive-xyz`, built
with `derive-xyz`, natively, into a scratch root with a throwaway fingerprint
key, at the deployment's cadences (`snapshot_secs = 300`, `discover_secs =
600`, `events_secs = 300`, `ledger_share = 0.25`). The wallet and the session
key were read from the vault's `mainnet` section by `gv run --only`. The
owner's wallet, alias `purse`, for an hour (10:43:57 to 11:43:57 UTC), the key
holding `trade:all` and `account_info`. No wallet, subaccount identifier, key
or amount is recorded.

```text
                                       owner, an hour
subaccounts, by alias                  purse_s1 SM, purse_s2 PM2, purse_s3 PM2 (holds the option)
snapshot passes                        12, 300.4 to 302.2 s apart
  private/get_all_portfolios           12: one a pass, for the three subaccounts
  a pass with neither answer nor gap   0
gaps                                   0
rows a snapshot                        margin_state 3, position_state 1, collateral 1
discovery runs                         6, boot included, each listing the same three
  key checks                           6, each the public lookup and private/session_keys
requests a minute, the wallet's        0.4: 12 snapshots, 6 listings, 6 key lists
  declared for the set                 0.4
  the share allows                     75
  unsigned lookups, not the wallet's   0.1
projected reads per subaccount         12, the newest the last snapshot's
the key's expiry, in the status        2027-02-25 10:31:39 UTC; no warning (14 days declared)
peak memory (RSS)                      21 MiB, from the ten-minute run below
cpu time                               0.06 s in ten minutes, below; about 0.4 s an hour, scaled
```

**One request read the whole wallet, every pass.** Three subaccounts, one
`private/get_all_portfolios` a snapshot: the declared cost is the spent cost,
0.4 a minute against the 75 a quarter of the wallet's budget allows. The key
was checked at boot and at each of the five discoveries after it, by the
unsigned lookup (which names the wallet) and the wallet's own list of keys,
before anything else was asked.

**The subaccounts are aliases everywhere but inside the answers.** The record
holds `account=purse` (the wallet's twelve answers and six listings) and
`account=purse_s1` to `_s3` (one binding each); the status names the same
four. The projection writes each subaccount's rows under its alias, twelve
reads each, and nothing under the wallet.

**Memory and CPU are from a second run of ten minutes** (11:58:53 to 12:08:53
UTC, a fresh scratch root, otherwise the same): `/usr/bin/time -l` stated 21
MiB maximum resident set (9.3 MiB peak footprint) and 0.06 s of CPU (0.02
user, 0.04 system) for two snapshot passes and a discovery run. The hour's own
figures were lost. The script stopped the ledger with `pkill -f` on its
command line, which `time`'s and `gv run`'s command lines also contain, so
`time` was stopped too and printed nothing (exit 143). The ledger itself
stopped cleanly both times ("asked to terminate; stopping cleanly"). The
second run anchored the pattern to the ledger's own command line.

## The Derive ledger in its container — 2026-11-27

`add-derive-account-ledger` task 6.5. `ledger:derive-xyz` installed at 13:19
UTC from `galata-datawatch:latest`, built from `8318e97`, at 1 CPU and 512M.
It runs beside `ledger:hyperliquid`, which was restarted onto the same image
at 13:22. It reads the owner's wallet, alias `purse`, with the session key
holding `trade:all` and `account_info`. Its wallet and key, and the
fingerprint key, are read from the vault by the `ledger-derive-xyz` token.
Read from the deployment's own record, projection and status at 14:20:

```text
snapshot passes                  13, 13:19:14 to 14:19:23, 300.3 to 301.3 s apart
  private/get_all_portfolios     13, one a pass for the three subaccounts
gaps                             0
misses, every account            0
discovery runs                   7, boot included, each listing the same three
projected reads per subaccount   13, the newest 14:19:23, the last snapshot's
  purse_s3                       margin 13, collateral 13, positions 26: two positions now
status                           the key's expiry 2027-02-25 10:31:39 UTC, no warning,
                                 nothing held, nothing stopped
```

**An hour deployed, as an hour native.** Every pass answered, and every
subaccount's newest rows are the last snapshot's, with its time.
- `purse_s3` holds two positions where it held one in the morning's runs;
  the projection carries both.
- The record and the projection stay owner-only, each venue in its own
  `venue=` partition.

## A stopped ledger, as the watcher tells it — 2026-11-27

`add-service-health-monitoring` task 6.3. galata-markets judges at
`/v1/health`, and galata-watcher asks it every minute and sends each finding
once and its recovery once. `ledger:derive-xyz` was uninstalled for twelve
minutes, twice, and capture was restarted once, all times UTC.

```text
first run, judge as built (dd0fd7c)
  14:26:21  the ledger's last pass
  14:30:06  uninstalled; its clean stop writes its status once more
  14:37:00  5 alerts: no-answer for owner, purse_s1, purse_s2, purse_s3; fold-not-reporting
  14:42:00  1 alert: not-reporting (14:30:06 + 660 s)
  14:42:06  installed again
  14:43:00  6 recoveries, one each; nothing repeated

second run, judge fixed (cc6e897)
  14:52:35  the ledger's last pass
  14:53:17  uninstalled
  15:05:00  1 alert: not-reporting
  15:05:17  installed again
  15:06:00  1 recovery; nothing else sent

capture restarted (judge as of cc6e897)
  15:06:43  installed again; 4 of 27 subscriptions held at 14 s
  15:07:00  1 alert: subscriptions
  15:08:00  1 recovery; all 27 held within 74 s of its start
```

**A stopped ledger is one fact.** As built, the accounts' and the fold's
ages were measured against the time of asking, and the ledger's own against
its last status. The clean stop rewrites that status, so for five minutes the
ledger looked alive while each account looked silent. Ages are now read
against the ledger's latest report, and not at all once it is not reporting.

**A restart is not a finding.** Capture subscribes in about a minute, so the
subscriptions rule now waits three minutes after capture's own start, as the
disconnection rule waits a minute.

The watcher's side held from the first run on:
- each identity was sent once and recovered once, and nothing repeated;
- `services.json` emptied on recovery;
- health stayed readable through both galata-markets reinstalls, with no
  `health-unreadable` alert.

## Hyperliquid's margin, read from its pages — 2026-11-27

`add-cross-venue-margin-optimiser` task 1.4. The pages were read directly on
2026-11-27, as the Markdown GitBook serves when `.md` is appended to a page's
URL:
- `trading/portfolio-margin`;
- `trading/margining`;
- `support/faq/portfolio-margin`.

**Initial margin is the same in both modes.** `trading/margining`:
"The margin required to open a position is
`position_size * mark_price / leverage`." Portfolio margin "is a
generalization of cross margin". It changes how a position's margin is
funded (insufficient balance "will automatically borrowed against eligible
collateral up to `token_balance * borrow_oracle_price * ltv`"), not what
opening it requires.

**Portfolio margin defines maintenance.** Quoted from
`trading/portfolio-margin`, "Liquidations":

```text
portfolio_margin_ratio = max_{borrowable_token} (portfolio_maintenance_requirement(borrowable_token) / portfolio_liquidation_value(borrowable_token))

where

portfolio_maintenance_requirement(token) = min_borrow_offset + sum_{dex} cross_maintenance_margin(dex) + borrowed_size_for_maintenance(token) * borrow_oracle_price(token)

portfolio_liquidation_value(token) = portfolio_balance(token) + min(borrow_cap(token), min(portfolio_balance(token), supply_cap(token)) * borrow_oracle_price(token) * liquidation_threshold(token))

liquidation_threshold(token) = 0.5 + 0.5 * LTV(token)

borrow_oracle_price(token) = median(HL_spot_USDC_price, HL_perp_mark_price * USDT_USDC_oracle, HL_perp_oracle_price * USDT_USDC_oracle)

USDT_USDC_oracle = 1 / HL_spot_oracle_price(USDC)

min_borrow_offset = 20 USDC
```

"The account becomes liquidatable when portfolio\_margin\_ratio > 0.95. All
notional values in the above definition are converted to USDC using
`borrow_oracle_price(token)`."

The inputs the calculation needs, and where each is stated:

| Input | Stated by |
|---|---|
| `cross_maintenance_margin(dex)`, per dex | `clearinghouseState` for each dex |
| `portfolio_balance(token)` | `spotClearinghouseState` balances |
| `borrowed_size_for_maintenance(token)` | `borrowLendUserState`, per token; the page names it and no answer field |
| `borrow_cap(token)`, `supply_cap(token)` | the page's user caps: USDC borrow 50M and supply 250M; USDT borrow 1M and supply 5M; BTC supply 200; HYPE supply 1M |
| `LTV(token)` | the page: HYPE 0.65, BTC 0.5 |
| the spot USDC price, perp mark and perp oracle per token | market data at the snapshot's time |
| `HL_spot_oracle_price(USDC)` | market data |
| `min_borrow_offset` | 20 USDC |
| the threshold | 0.95 |

What the pages leave open, for task 3.2 and its check (3.3, 3.5):
- **Which tokens the outer `max` runs over.** "Borrowable token" is not
  listed. The caps name USDC and USDT as borrowable, and BTC and HYPE as
  supplied.
- **The liquidation value's parentheses.** As written, the term's `min`
  takes `borrow_cap` against a value in USDC. Whether it is summed over the
  collateral tokens is not said.
- **The venue states the ratio itself**, as `portfolioMarginRatio` in
  `spotClearinghouseState` (`add-hyperliquid-portfolio-margin-state`), with
  each token's available-after-maintenance. galata's figure is checked
  against that ratio (design D4).

**The pages disagree on one entry condition.** `trading/portfolio-margin`
requires account value under $25M, and the FAQ "under $5,000,000". The FAQ
also requires no open positions, orders or TWAPs when it is switched on.
Neither condition changes how an account already on it is margined.

## Each venue's perpetual, read live — 2026-11-27

`add-cross-venue-margin-optimiser` task 1.3, revised the same day: no Derive
capture is deployed, so the optimiser reads funding and books from the
venues when advice is asked for. Read for BTC at about 17:24 UTC, with no
credential.

| | Derive | Hyperliquid |
|---|---|---|
| Funding | `public/get_ticker` `{"instrument_name": "BTC-PERP"}` (REST, 352 B): `f`, "current hourly funding rate" | `info` `{"type": "metaAndAssetCtxs"}` (REST, 72,680 B, every market): `funding` per market, hourly |
| Funding read | 0.000012240 | 0.0000125 |
| Best bid and ask | the same ticker: `b`/`B` and `a`/`A`, price and size | the book |
| Book | websocket only: subscribe to `orderbook.BTC-PERP.1.10` at `wss://api.derive.xyz/v3/ws`; the first snapshot came 0.3 s after the acknowledgement | `info` `{"type": "l2Book", "coin": "BTC"}` (REST, 1,581 B) |
| Book levels | 1, 10, 20 or 100 a side, by the channel's name; `[price, size]` pairs | 20 a side; `{px, sz, n}` |
| Time stated | ticker `t`, book `timestamp`, in ms | `time`, in ms |

Also stated, and needed elsewhere:
- **Hyperliquid's context** gives the perp's `markPx` and `oraclePx`, two of
  the three prices in portfolio margin's `borrow_oracle_price`.
- **Hyperliquid's `maxLeverage` for BTC** is 40, from `meta`.

## Derive's margin simulation, scopes and limits, read from its pages — 2026-11-27

`add-cross-venue-margin-optimiser` task 1.5. Read directly, as the Markdown
Derive's documentation serves (`docs.derive.xyz/llms.txt` lists the pages):
- `api-reference/subaccounts/privateget_margin`;
- `authentication/access-scopes` and `api-reference/session-keys/privatesession_keys`;
- `rate-limits`.

**`private/get_margin`**, signed with `X-DeriveWallet`, `X-DeriveTimestamp`
and `X-DeriveSignature`, as the ledger's reads are:
- **Request:** `subaccount_id` (required), and optionally
  `simulated_position_changes` and `simulated_collateral_changes`.
  - A position change is `{instrument_name, amount, entry_price}`.
    `entry_price` is "perps only: entry price to simulate against; mark price
    when omitted".
  - A collateral change is `{asset_name, amount}`.
  - `is_delayed_liquidation` defaults to false.
- **Answer:** `pre_initial_margin`, `pre_maintenance_margin`,
  `post_initial_margin` and `post_maintenance_margin`, as USD decimal
  strings; `is_valid_trade`; and `subaccount_id`.
- **The figures are net**, not requirements: "mark-to-market value minus the
  requirement — so positive means healthy." So the margin a trade uses is
  pre minus post, and for an option that change includes the option's mark,
  since only a perp takes an entry price (design.md's measured trade: "the
  simulation marked the put at its current value and credited no
  premium").
- **It ignores resting orders:** "Does not take open-order margin into
  account."
- **It uses the subaccount's own manager**, so its margin type: standard or
  `PM2`.

**A key's scopes are read with `private/session_keys`.** It lists every key
registered to the wallet with its protocol and off-chain scopes, the
ledger's existing check (`add-derive-account-ledger`, D4). Protocol scopes
form a tree under `admin`: `trade`, `transfer`, `withdraw`, `liquidate`,
`set_session_key`, `vault`. Off-chain scopes are exact: `account_info` and
`block_trade`. "A session key with no scopes is a purely read-only session
key."

**Limits are per wallet, not per key.** `private/get_margin` is a read, so
of the `non_matching` class.
- **Mainnet reference:** "5 TPS → 25 points / 5s window", a fixed window,
  one point a request. It is shared with the ledger's reads, since budgets
  are "wallet-scoped, not per-subaccount or per-session-key".
- **Without a credential:** 5 TPS per IP.
- **Live budget:** `public/getRateLimits` states it.
- **Rejection:** `-32000` with `data` "Retry after {ms} ms". Nothing is
  queued.
- **Five placements** are five simulations, inside one window.

## galata's portfolio margin ratio against Hyperliquid's — 2026-11-27

`add-cross-venue-margin-optimiser` task 3.5. `galata_margin::agreement`
computed the ratio of every recorded snapshot of the owner's portfolio-margin
account `acct`, 310 of them from 2026-11-26 15:51 to 2026-11-27 17:42 UTC, and
compared it with the `portfolioMarginRatio` the venue stated in the same
pass.
- **Inputs:** each dex's maintenance, the spot balances and their LTVs, and
  the borrows, joined within 5 s of the ratio's receipt.
- **HYPE's price:** the median of its mark and oracle from the tape, at most
  148 s old. The spot price the venue's median also takes is not captured.
- **The run:** a throwaway program in the scratchpad over an export of the
  projection, both kept out of the repository. Every snapshot had a figure.

```text
snapshots                     n    largest disagreement   median |d|    p95 |d|      galata above/below
flat (the venue states 0)     89   0                      0             0            0/0
positions, USDC only          47   -0.0000030             0.00000065    0.0000013    2/45
positions, HYPE collateral   174   -0.00013572            0.00006329    0.00011017   3/171

within 0.0001: 89, 47, 137 of 174    within 0.001: all 310    within 0.005: all 310
```

**The formula, read as the record fits it** (`galata_margin::hyperliquid`):
- **A token counts only the dexes it collateralises.** Read literally, USDT0
  with no balance would set the maximum at about 0.049, against the venue's
  0.027.
- **The 20 USDC offset applies only while the token is borrowed.** Without
  it, USDC-only snapshots agree to 3e-6, and a flat account is 0 as the
  venue states. The record holds no borrow, so the borrowed path is
  untested against the venue.

**What the disagreement is.** USDC-only snapshots differ by the movement of
marks between the dex answers and the spot answer, read moments apart. With
HYPE, galata reads below the venue in 171 of 174, about 0.00006: galata's
HYPE credit is a little high, as a median that lacks the spot price would
make it.

**The tolerance is the owner's to declare** (`[margin] agreement_tolerance`).
- **At 0.001 or above,** every snapshot agrees and no Hyperliquid figure is
  labelled.
- **At 0.0001,** 37 of the 174 HYPE snapshots would be labelled estimates.

## The account's orders, trades and PnL, as each venue answers — 2026-11-27

`add-account-vocabulary-orders` tasks 1.1 to 1.3. One read of each, for
the owner's accounts, read-only:
- **Hyperliquid**, by address: open orders on the main dex and `xyz`, order
  history, and the portfolio's PnL history.
- **Derive**, signed with the ledger's key, wallet-wide: order, trade and
  funding history over 30 days, and value history over a day.

The fixtures are scrubbed and saved beside the ledgers' own:
- `tests/fixtures/hyperliquid/ledger-open-orders-empty.json`,
  `ledger-historical-orders.json` and `ledger-portfolio.json`, flat as that
  folder's are;
- `tests/fixtures/derive_xyz/ledger/get_order_history.json`,
  `get_trade_history.json`, `get_funding_history.json` and
  `get_subaccount_value_history.json`.

Replaced with stand-ins of the same shape: addresses, signatures, long hex,
`cloid`s, subaccount ids, `oid`s (one stand-in per order, so an order's rows
still share it), UUIDs, nonces, every non-zero amount, every coin and
instrument name, and the price a trigger condition writes into words. Every
time is shifted by one withheld offset, so order and gaps survive. A scan of
the output found none of the 659 replaced originals.

```text
Hyperliquid
  frontendOpenOrders {user, dex}   a list of orders; empty on both dexes at the read (nothing rested)
  historicalOrders {user}          221 rows for 111 orders, one row per status change:
                                     {order: {oid, cloid, coin, side, orderType, origSz, sz, limitPx,
                                      triggerPx, triggerCondition, isTrigger, isPositionTpsl,
                                      reduceOnly, tif, timestamp, children}, status, statusTimestamp}
                                   statuses seen: open, filled, canceled, triggered,
                                     reduceOnlyCanceled, reduceOnlyRejected
                                   types seen: Limit, Market, Take Profit Market; tpsl absent
  portfolio {user}                 8 windows: day, week, month, allTime and perp…; each holds
                                     accountValueHistory and pnlHistory as [time ms, "value"], and vlm

Derive, wallet-wide (subaccount_id 0 in the answer)
  get_order_history                {orders, pagination {count, num_pages}}; 3 orders
                                   ONE ROW PER ORDER, at its latest status (filled, cancelled), with
                                     order_id, instrument_name, direction, order_type, time_in_force,
                                     amount, filled_amount, limit_price, trigger_price, trigger_type,
                                     trigger_price_type, order_status, cancel_reason,
                                     creation_timestamp, last_update_timestamp, subaccount_id,
                                     signer, nonce, signature
  get_trade_history                {trades, pagination}; 2 trades, with trade_id, order_id,
                                     subaccount_id, instrument_name, direction, trade_amount,
                                     trade_price, trade_fee, realized_pnl, liquidity_role,
                                     mark_price, index_price, timestamp, tx_hash
  get_funding_history              {events, pagination}; none: the owner holds no perpetual
  get_subaccount_value_history     {subaccount_value_history, pagination}; 16 points for 2
                                     subaccounts over a day at period 3600, each {subaccount_id,
                                     timestamp, subaccount_value, initial_margin,
                                     maintenance_margin, margin_type, currency}
                                   accepted wallet-wide, which the design assumed was not
```

**What this changes in the design:**
- **Derive states an order once, at its latest status.** Hyperliquid states
  every status change. So a Derive order update is a change the ledger sees
  between two reads, identified by order id, status and
  `last_update_timestamp`. A change that both happens and is superseded
  between two reads is not seen by REST. Change 2's `{id}.orders` stream sees
  it.
- **Derive's value history takes the wallet**, so it is one request a
  cadence, not one per subaccount.
- **Hyperliquid's order history reaches the most recent orders only.** 221
  rows reached back weeks for this account. The record begins at the first
  read.
- **No open order rested on Hyperliquid at the read.** A non-empty set's
  rows have the shape of `historicalOrders`' `order`, which the tests use.
- **No Derive funding event exists for this account.** The funding
  normaliser's test uses Derive's documented event shape, stated so.
- **Hyperliquid stamps a market take-profit's `triggered` and `filled`
  in the same millisecond.** The two are told apart by status, which is
  part of an update's identity, so both are kept.
- **A Hyperliquid spot fill failed its whole fills page** (2026-11-28,
  counted over the live record, values never read): 90 of 335 recorded
  pages would not normalise, each refused because `@…` is no ticker. With
  `Fill` naming its market as text, 426 of 426 pages normalise. The record
  grew at the walk's own pace, a page each pass: 12 in the hour before the
  deploy and 12 in the hour after.
- **Hyperliquid's order history holds spot orders.** 8 of the 221 rows name
  a spot pair (`@…` or `…/…`), which a ticker cannot hold, so an order names
  its market as text.

## The account streams, held ten minutes — 2026-11-28

`add-realtime-account-ledger` tasks 1.1 and 1.2. One connection to each
venue for ten minutes, for the owner's accounts, read-only:
- **Hyperliquid**, by address, nine user subscriptions;
- **Derive**, after `public/login` with the ledger's session key, each
  subaccount's three channels.

The secrets came from the vault through `gv run --only`. No address, wallet
or subaccount id was printed, and the frames were kept raw only in a private
scratch folder.

```text
Hyperliquid                         messages   bytes    a minute     first frame
  clearinghouseState, dex ""         120        51,960   12 (max 13)  {dex, user, clearinghouseState}
  clearinghouseState, dex "xyz"      120        52,320   12           as above
  openOrders, dex ""                 120        12,720   12           {dex, user, orders}
  openOrders, dex "xyz"              120        13,080   12           as above
  spotState                          120        92,437   12           {user, spotState}
  userFills                            1         9,680   -            {isSnapshot: true, user, fills}
  userFundings                         1        11,784   -            {isSnapshot: true, user, fundings}
  userNonFundingLedgerUpdates          1         1,896   -            {isSnapshot: true, user, nonFundingLedgerUpdates}
  orderUpdates                         0             0   -            (none: it speaks on a change)

Derive
  public/login                       answered in 237 ms: {result: [the wallet's 3 subaccount ids]}
  subscribe, 9 channels              each "ok"
  {id}.balances, .orders, .trades    0 frames in ten minutes: no subaccount traded
```

- **Every subscription was acknowledged**, the dex-scoped ones with their
  dex (`subscriptionResponse`).
- **Hyperliquid pushes state every 5 seconds, changed or not.** Each push of
  `clearinghouseState`, `openOrders` and `spotState` is the whole state, in
  the REST answers' shapes. A frame adds its `dex` and the account's `user`,
  which is the address and is scrubbed from every fixture.
- **The event streams open with a snapshot** tagged `isSnapshot`, then speak
  only on a change. The fills snapshot holds perp and spot fills. A streamed
  funding row is flat, `{time, coin, usdc, szi, fundingRate, nSamples}`,
  where REST's carries the same under `delta`.
- **Derive's login answers with the subaccount ids**, so the ledger subscribes
  without a second request. Its channels push only on a change. With no
  trade in the ten minutes, there is no frame of them to keep, and their
  normalisers are tested against the documented shapes until one is
  recorded.

**The rate published, coalesced (design D3).** At most one set a second per
account and kind:
- Hyperliquid's pushes come every 5 s, so dex-scoped kinds (margin,
  positions, open orders) publish at most two sets every 5 s, one per dex
  push that falls in a different second. Account-wide kinds (balances,
  portfolio and token margin) publish one.
- **A set identical to the last one published for its account and kind is
  not published again.** The venue's timer is not a change, and the newest
  message still states the account's state. Whether the stream is alive is
  the status's to say (design D7).
- An idle account therefore publishes almost nothing. One whose state moves
  every push, with positions marked to market, publishes about what it
  receives: some 22 KB a minute for the main account, about 32 MB a day.

**Projected size over seven days**, the account stream's `max_age`:
- Hyperliquid, at most about 220 MB, an account in positions all week;
- Derive, a snapshot every 300 s and its pushes on a change, under 10 MB;
- events, a few hundred a day, under 5 MB.

That is about 0.24 GB beside the market window's 2 GB cap, inside the
broker's 4 GB file store. `ACCOUNTS` keeps no byte cap of its own
(`max_bytes: -1`), so the store's is the bound.

Fixtures, scrubbed, none of the 87 replaced values left:
- `tests/fixtures/hyperliquid/ledger-ws-*.json`: both dexes'
  `clearinghouseState` and `openOrders`, `spotState`, and the three
  snapshots. The fills keep perp and spot rows; the ledger updates are
  `send` and `withdraw`.
- `tests/fixtures/derive_xyz/ledger/ws_login.json` and `ws_subscribe.json`.

## The account vocabulary, an hour deployed — 2026-11-28

`add-account-vocabulary-orders` task 6.1. `3374519` built into
`galata-datawatch:latest`, both ledgers reinstalled at 04:19 UTC, read at
05:20 (counts only):

```text
projection, rewritten 05:19–05:20     orders  order_updates  fills  funding_payments  pnl_history
  hyperliquid acct                      0        221          233       1,171             450
  derive-xyz purse_s3                   1          3            2           0              25
  derive-xyz purse_s2                   0          0            0           0               1
  derive-xyz purse_s1                   0          0            0           0               0
```

- Hyperliquid's PnL points grew from 325 to 450 over the hour, every window's
  newest point each pass. Its funding gained the hour's payment, and Derive
  `purse_s3` its hourly value point.
- **The fold is clean on both venues**: 13 spot fills counted apart, 12 books
  on Hyperliquid, no break, skew or snapshot difference. Derive folds each
  subaccount on its own.
- Neither ledger's log warns, and neither stopped.
- The fills walk recorded 12 pages in the hour before the deploy and 12 in
  the hour after, one each events pass.

## The account stream, deployed — 2026-11-28

`add-realtime-account-ledger` task 7.2. `0968f9f` deployed at 06:01 UTC,
both ledgers publishing as `ledger-<venue>` from 06:01:52. Read at the
broker's restart at 07:23:00, from its own `stream applied` line (counts
only):

```text
ACCOUNTS, 81 minutes                 2,529 messages     2,116,831 bytes
per hour                            ~1,870 messages     ~1.57 MB
over seven days, at this rate                           ~0.26 GB
```

- That is the measured stream, against the 0.24 GB projected above. It is
  an upper bound for this quarter of the day: the ledgers were restarted
  at 07:17 (`63d1de3`), and each run publishes every current set at its
  start.
- **Each event once.** Every event on the stream from position 0 was read
  through galata-markets' `/v1/accounts/live` (`add-markets-accounts`) at
  07:25, and counted by the ledger's identity:
  - 225 events: 217 PnL points, 5 order updates, 2 fills and 1 funding
    payment;
  - no identity twice, positions increasing, no address.
- Both ledgers' streams stayed connected through the hour, and both
  publication cursors advanced with no unacknowledged publish.
- **The first hourly compaction failed part-way on both ledgers**, at
  07:01:54. Each compacted the whole shared record, not its own venue's,
  and both did it in the same second.
  - No row was lost: a replacement is written before any original is
    removed. The projection's counts held or grew, and the fold found no
    break.
  - Fixed in `63d1de3`, which compacts `venue=<its venue>` alone.

## The signals that overlapped, and the EWMA covariance in Rust — 2026-11-28

`add-galata-quant` tasks 4.1 and 4.2. Read from the segments set aside on
2026-11-24 (`var/tape.set-aside/kind=signals`), and from a run of each
calculator over the live tape's candles.

**Why `date=2026-11-18` held nine overlapping pairs.** Each signals segment
claims a single instant, `[computed, computed]`, and every overlap was three
(or two) segments claiming the same one:

```text
t-1794986576520922_…_1556_0   carry     81 rows   run carry-1794986576520922
t-1794986576520922_…_1557_0   carry     81 rows   run carry-1794986576520922
t-1794986576520922_…_1558_0   carry     81 rows   run carry-1794986576520922
t-1794986587683051_…_1640_0   backtest 243 rows   run backtest-1794986587683051   (and _1641, _1642)
```

- **One run, committed again and again.** The same rows, `run_id` and
  `code`, written by consecutive processes (pids 1556, 1557, 1558) within a
  second, at 07:22 UTC. That is not the schedule (:15 and :45), and the
  lane's runner does not retry, so it was a hand-run commit repeated over
  hand-offs that were still there.
- **`galata-signals-commit` let it happen.** It writes whatever run it is
  handed, and a hand-off it already committed is the same run again.
- The Rust calculator refuses a run whose instant is already on the tape,
  under the tape's exclusive hold. In that hold it also reads the cursor
  again, so of two runs at once a horizon is stored by one
  (`galata-signals`, `store::commit`).

**The EWMA horizons, Rust against `py/signals`.**
- Both computed `varcov` over the live candles (the tape linked read-only
  into two scratch roots), `--now 2026-11-28T16:15:00Z`. That covered 30m,
  1d and 1w, and from them beta, absorption, surprise and turbulence.

```text
rows                         py/signals 315    galata-signals 315
only on one side             none
fields that differ           none   (absent reasons, n_eff, asof, target,
                                     after_gap, model, params, flags)
largest value difference     2.2e-15 relative
time                         galata-signals 7.5 s
```

- **What the run said:**
  - 30m held nine instruments at 07:00, the tape's newest complete
    half-hour;
  - 1d and 1w were absent, "the first origin has 32 joint returns, under
    the warm-up 33 at lam=0.94: it starts at ANT's first return". ANT was
    listed on 2026-10-26.
- **The four instruments added today** (SKHX, BRENTOIL, AMD, BABA) held no
  closed half-hour yet, so the 30m sample is nine instruments.
- **Once they hold one**, the joint sample starts at the latest of their
  first bars on the tape. Capture walks each new instrument's venue history
  back, so for 1d that may be far back. Until it holds 33 joint returns, a
  horizon is written absent with that reason. That is the joint sample's
  rule, not a fault.

## Derive's delta — 2026-11-28

`add-risk-controls` task 4.1, read through galata-markets from the owner's
Derive subaccount (`position_state`). The amounts and figures are the
owner's and are not recorded here; what the reading settles is the unit.

**Derive states delta per contract, not for the position.**
- A perpetual states a delta of exactly 1.0 whatever its amount.
- A short put states the delta of one put (about −0.4 at the time), not the
  amount times that.

So a position's exposure in its underlying is amount × delta, and galata-risk
counts Derive positions so (`book::units`). Derive's index is valued at the
Hyperliquid mark of the underlying, a proxy each published measurement
states.

**The first measurement** (`galata-risk --print-once`, then the deployed
service) covered both venues, and needed no position marked unmeasured:
- a Derive perpetual and two short options on one underlying netted to
  nearly nothing;
- one Hyperliquid position carried almost all of the VaR.

No limit is set: the owner wants risk reported, not limited. Every limit
reads `not_set`.

## Derive's gamma and vega — 2026-11-29

`extend-book-risk` task 1.1. Two options of one ETH expiry, read through
galata-markets from the owner's subaccount (`position_state`), beside
Derive's public `get_ticker` for the same instruments (`option_pricing`:
`g`, `v`). Amounts are the owner's and are not recorded here.

**Gamma and vega are stated per contract, as delta is.** The position rows'
`gamma` and `vega` equal the ticker's `g` and `v` for one option, to four
or five significant figures, whatever the position's amount.

**Units.** Gamma is per USD of the underlying. Vega is USD per volatility
point (0.01 of implied volatility): Black–Scholes S·φ(d₁)·√T/100 at the
ticker's forward, implied volatility and time to expiry reproduces the
stated vega to within 1%.

So an underlying's gamma is Σ amount × gamma and its vega Σ amount × vega,
and galata-risk computes them so (`extend-book-risk` D4, D5).

## The ledger's memory, bounded — 2026-11-30

`bound-ledger-memory`. From 00:23 the Hyperliquid ledger was killed at its
512 MiB container limit about 15 s after every start (exit 137, about 200
starts in 50 minutes). Profiled natively on a copy of its record, publishing
nothing:

- **The record:** 14 MiB on disk, **171 MiB of raw answers**, 164,653
  payloads. It grew about 1 MiB a day until 11-27 and 60–90 MiB a day from
  11-28, mostly `margin`, `balances` and `order_updates`.
- **What the running ledger held:** every normalised row since the record
  began. That was 416,000 rows: `token_margin` 158k, `balances` 95k,
  `margin` 63k, `positions` 55k, `portfolio_margin` 32k, and about 2,800 rows
  of fills, funding and ledger updates. On top of that, 95 MB of identity
  strings.
- **Two more whole-record reads at every start:** `Bindings::read` and the
  publication's `load` each collected the venue's whole record, about
  250 MiB transient each, before anything was folded.

**Physical footprint** (macOS `vmmap --summary`; resident size also counts
about 190 MiB of the binary's own code pages), same record copy, same machine:

| | before (`cac8912`) | after |
|---|---|---|
| at 3 s, boot | 87 MiB, peak 337 MiB | 8 MiB |
| peak in the first minute | 841 MiB | 223 MiB |
| at 63 s | 694 MiB | 119 MiB |

The fold report on the same record matches the old ledger's:
- 0 snapshot differences, 0 breaks and 0 skews, before and after;
- 13 books, 86 realised agreements and 13 spot fills, before and after;
- snapshot agreements 114,360 after against 114,738 before.

The 378 checks missing are the last ten minutes of snapshots, which wait for
the next events read before they are checked (the settling allowance, twice
`events_secs`).

## One algo's container, an hour on the deployment — 2026-11-30

`add-algo-runner`, task 7.5. The example algo (`galata-algo`'s `quiet`
example: one instrument's quotes, no order) ran as one algo's service on this
Mac mini (64 GiB, 18 cores), from `galata-algos-trial:measure` built at
`d0b8151`, against the live broker and galata-markets, enabled, under the
`algo:<name>` launch line, at `--cpus 1 --memory 256M`. Apple `container`
1.7.1. Sixty samples a minute apart, 05:02 to 06:03 UTC: the guest's figures
from `container stats`, and the host's resident memory and CPU of the VM's
process (`com.apple.Virtualization.VirtualMachine`), the container's runtime
(`container-runtime-linux`) and the `container run` client.

| | measured |
|---|---|
| the runner, inside the VM | 20.6 to 21.4 MiB; 0.13% of a CPU over the hour |
| the VM's process, on the host | 415 MiB as it booted, then a median of 85 MiB (45 to 415); CPU 0.3% median, 5% at most |
| the runtime | 18 to 38 MiB |
| the `container run` client | 11 to 17 MiB |

- **The VM, not the runner, is an algo's cost on the host**: about 140 MiB
  once it settles, and close to 470 MiB for the first minute, as the VM's
  pages are touched at boot and then given back. Ten algos settle near
  1.4 GiB and could briefly ask 4.7 GiB if all started together.
- **256M is the limit stated for an algo** (`config/containers.conf.example`):
  the runner uses 21 MiB of it, so the limit is headroom for an algo's own
  state, not for the runner. It bounds the guest; the host's figure above is
  outside it, and is what the `reserve` arithmetic should carry if algos
  multiply (design D12).
- **No failure and no order in the hour**: its report stayed `running`, with
  market data received to the last sample.

## Two derive-xyz restarts the record does not mark — 2026-12-01

`record-restart-gaps-for-watched-pairs`, its open question. `derive-xyz`
declares no instruments and follows four pairs from the watchlist (ETH-PERP,
ETH-USD and two ETH options). Before that change, a restart wrote no gap for a
watched pair; at its first deploy, the gap ran only to the start, not to the
handover's subscription. Both restarts were clean stops, for deploys. Their
holes are **left unmarked in the record**: capture alone appends to the
archive, and no maintenance tool writes a gap after the fact. They are stated
here instead.

The times are from the archive's `quotes` (each pair's last receipt before the
stop, and its first after) and the capture log (the stop, the start and the
handover).

| | 20:14 restart | 22:09 restart |
|---|---|---|
| asked to terminate | 20:14:04.703 | 22:09:16.183 |
| last receipt before the stop, per pair | 20:14:03.925 to 20:14:04.399 | 22:09:13.398 to 22:09:15.627 |
| the new process started | 20:14:06.693 | 22:09:17.667 |
| the watchlist read, handing over | 20:14:22.918 | 22:09:32.186 |
| handed over | 20:14:24.088 | 22:09:33.358 |
| first receipt after, per pair | 20:14:24.361 to 20:14:25.613 | 22:09:33.480 to 22:09:34.425 |
| the hole, per pair | 20.4 to 21.2 s | 18.2 to 21.0 s |
| what `kind=gaps` holds | nothing | `downtime` 22:09:15.627 to 22:09:17.667, each pair |
| unmarked | the whole hole | 22:09:17.667 to the handover, about 15.7 s |

- **Treat both windows as gaps** when reading `derive-xyz` quotes for
  2026-12-01: the record's continuity across them is not evidence of
  coverage.
- **Since `8ca4bc6` (2026-12-02 00:36) a restart marks all of it**: each pair
  gets a `downtime` gap from the last durable receipt to the start, and one
  from the start to the handover's subscription, contiguous (00:36:25.243 to
  00:36:26.682 to 00:36:46.080 at that deploy).

## Hyperliquid sub-account execution, probed on mainnet — 2026-12-02

`add-hyperliquid-algo-execution`, task 1.1. `crates/galata-exec/examples/probe.rs`,
signed by galata-exec's own API wallet approved by the master, on the
master's one sub-account. No algo was involved. The answers are kept in
`crates/galata-exec/tests/fixtures/probe/`, every address replaced by its
role and no price or size.

| Fact | Measured |
|---|---|
| An order signed by the API wallet with `vaultAddress` set to the sub-account | **Rests on the sub-account** (`order_on_sub.json`), so the vault byte and address after the nonce are signed as the venue checks them. The API wallet cancels it the same way (`cleanup_cancel.json`). |
| The sub-account's mode | `unifiedAccount`: its USDC is a spot balance, and `clearinghouseState.withdrawable` reads 0. Margin is read from the spot state. Unified accounts are capped at 50,000 actions a day. |
| `scheduleCancel` on the sub-account | **Refused**: "Cannot set scheduled cancel time until enough volume traded. Required: $1000000. Traded: $0." (`schedule_cancel_on_sub.json`). The volume counted is the sub-account's own: the master's is not $0. |
| `subAccountTransfer` signed by the API wallet | Refused, but **not because of the signer**: "Action disabled when unified account is active" (`sub_account_transfer_by_agent.json`). Whether an API wallet may sign one is still unknown. galata-exec cannot build it either way: its `Action` has no transfer. |
| `cloid` on the master's recorded orders and fills | Orders placed with one carry it; **fills carry it themselves**, and every fill of such an order also joins it by `oid` (`cloid_fields.json`). |

The probe order was post-only, at the minimum size, 30% below mid; it did
not fill, and nothing was left open on the sub-account.

**What follows** (owner's decision, 2026-12-02): with no venue deadline
until the sub-account has traded $1M, galata-exec cancels every open order
on its account when it starts, a separate guard with its own API wallet
cancels them when galata-exec's heartbeat stops, and galata-exec sets the
venue deadline once the venue accepts it.

## The Hyperliquid master signed for with no vault, probed on mainnet — 2026-12-04

`add-exec-shared-accounts`, task 5.4 (design D4). `crates/galata-exec/examples/probe.rs`,
step `master`, signed by galata-exec's own API wallet, the one the master
approved and that already signs for its sub-account. No new key or wallet,
and no algo, was involved. The answers are kept in
`crates/galata-exec/tests/fixtures/probe/`, with no address, price or size.

| Fact | Measured |
|---|---|
| An order signed by the API wallet with **no `vaultAddress`** | **Rests on the master** (`order_on_master.json`): the venue acts on the account that approved the wallet. It was listed among the master's open orders. |
| A client-marked client id (`galata_wire::client_id`) on such an order | Accepted, and the master's open orders list the order under it, so galata-exec can tell its own orders there by the id alone. |
| A cancel by order id, signed the same way with no vault | `success` (`cancel_on_master.json`); the venue then states the order `canceled` (`order_status_on_master.json`). |
| The master's other open orders | As many after as before: nothing else was touched. |

The probe order was post-only, at the minimum size, 30% below mid; it did
not fill, and it was cancelled about a second after it was placed.

**What follows**: a shared master needs no key of its own. galata-exec signs
for it by leaving `vaultAddress` out, as `[exec.<venue>] shared` is built to.

## Projecting the trailing window, ten weeks on — 2026-12-05

*Behind `project-closed-days-nightly`, and behind the flows container's memory
limit.* The flow's own run, `project-the-recent-days` over
`[2026-12-02, 2026-12-06)`, in the lane's container, read from cereyan's run
store and the container's cgroup:

```
  hyperliquid   32,660,938 payloads → 38,582,655 rows in 6,940 segments
                (4,615 replaced, 34 unparsed)                      186 s
  derive-xyz                                                        25 s
  container memory.peak, the run the only writer since start   19.24 GiB
```

Against 2026-09-24's 961,725 payloads in 7.72 s, the rebuild is faster per
payload (about 175,000 a second against 125,000) and 34 times the volume:
from 2026-12-03 a hyperliquid day holds about 210 MB of compacted quotes,
against 144 MB the day before. **At a 12G limit every hourly run was killed
(`exited -9`) from 2026-12-03**, and the tape stopped at 13:49 UTC that day
until the limit was raised to 20G on 2026-12-05. The peak includes page cache,
which the kernel can reclaim, so the working set is below it; how far below
was not separated.

**What follows**: the three closed days are rebuilt only by the 00:40 run.
The limit still follows the largest day, since the nightly run reads one,
so this saves the hourly CPU and the record's hold, not the peak.

## A wide segment, read a few rows at a time — 2026-12-05

`bound-ledger-record-read`, task 1.1. `cargo run --release --example wide`
(`crates/galata-segments/examples/wide.rs`), built and run in the
`rust:1.98.1-bookworm` image on the deployment's machine, arm64 Linux.

The segment: 800 rows of 750 KB, written by this crate's writer in four
calls of 200 rows, zstd. One row group, 600 MB uncompressed, 8.5 MB on
disk: the shape a fold of a day of order-history answers writes while row
groups are bounded by rows alone.

| Rows decoded at a time | Peak resident |
|---|---|
| 1 | 11 MiB |
| 2 | 11 MiB |
| 4 | 13 MiB |
| 8 | 21 MiB |
| 16 | 34 MiB |
| 64 | 55 MiB |
| the whole segment collected (`read_segment`) | 583 MiB |

**What follows.**
- A read is bounded by the batch asked for, not by the row group or the
  file: the pages of a segment written from 150 MB batches are still a row
  or two each, because the writer closes a byte-array page at its size limit
  within a batch. A segment already written as one row group is read within
  the same few megabytes.
- **Measure memory on Linux.** The same reads on macOS, by `/usr/bin/time
  -l`: 16 MiB at one row, 227 MiB at eight, 589 MiB at sixteen. Its peak
  resident figure counts large blocks the allocator has freed and not yet
  given back, so it rises with the size of each allocation, not with what
  is held. The figures of the ledger's start in this change's proposal
  (1.4 GiB and 2.76 GiB) were taken on macOS and are upper bounds for that
  reason; task 6.1 takes them again on Linux.

## The row-group byte bound against capture's widest dataset — 2026-12-05

`bound-ledger-record-read`, task 2.5. A copy of one closed day of Hyperliquid
quotes from the capture archive: one compacted segment, 9,013,899 rows,
207.9 MiB on disk, 1,449 MiB uncompressed.

| | As written before the bound | Rewritten through the streamed read and the bounded writer |
|---|---|---|
| Row groups | 551 | 551 |
| Rows a group | 16,384 (the last 2,699) | 16,384 (the last 2,699) |
| Uncompressed a group | 2.6 MiB | 2.6 MiB |
| On disk | 218,037,292 bytes | 217,963,617 bytes |
| Full read | 1,060 ms | 973 ms |
| One minute inside the day | 2.28 ms, one group | 2.29 ms, one group |

The rewrite took 3.3 s, a row group a piece.

`cargo run --release --example codec` over the same copy, for the record:
zstd 15.1% of raw (lz4 26.5%), full read 2,580 ms. That example writes each
1,024-row batch as a segment of its own, so it says nothing about row
groups; the table above is the answer to this task.

**What follows**: `ROW_GROUP_BYTES` (32 MiB decoded) does not change how
this dataset is grouped. Its groups are a twelfth of the bound at the row
bound. The byte bound only closes groups of rows wider than about 2 KB,
which in this tree is the ledger's fetched answers.


## A ledger's start and a day's fold, before and after the bounded read — 2026-12-05

`bound-ledger-record-read`, task 6.1. A copy of the live Hyperliquid ledger
record taken at 01:10 UTC: 6,067 segments, 93 MB on disk, its closed days
folded by the running ledger. Its largest segment is one account's order
updates of 2026-12-04: 1,753 answers, 33.0 MB on disk, 829 MB decoded, one
row group.

Each read below is one process, on Linux (the Rust build image, arm64), its
peak resident memory read from `VmHWM`. "Before" is `c620da1`; "after" is
this change. Both replayed the same count of payloads and the same bytes.

| A start's read | Payloads | Of payload | Before | After |
|---|---|---|---|---|
| The accounts (`ledger::accounts`) | 2,394 | 1 MB | 6 MiB | 7 MiB |
| One account's events, every event kind (`ledger::events`) | 9,675 | 1,001 MB | 1,230 MiB | 40 MiB |
| The venue's whole record (`ledger::publish`) | 920,792 | 2,227 MB | 1,734 MiB | 141 MiB |

| Folding the day of 829 MB | Before | After |
|---|---|---|
| Peak resident | 394 MiB | 46 MiB |
| Segments | 24 into 1 | 24 into 1 |
| Row groups written | 1 | 25 |
| On disk | 32,981,478 bytes | 31,803,476 bytes |

The fold's input was the day cut back into a segment an hour, as it stood
before the ledger folded it. The segment the ledger folded, the one folded
here before the change and the one folded after it hold the same 1,753 rows
in the same order (every column but the schema version hashed, row by row).

**What follows**:

- A start's largest read went from 1,734 MiB to 141 MiB: 8% of what it
  was, and 5% of the 2,757 MiB macOS reported for it in this change's
  proposal. The fold is 12% of what it was, and 5% of the 848 MiB macOS
  reported.
- The whole-venue read holds more than one piece because it has a segment
  open for every account and kind that overlaps the moment being replayed,
  a piece of each. It no longer follows the largest file: the events read
  holds 40 MiB over the 829 MB segment.
- The record already written stays as it is. These figures are of reading
  it, not of the order histories archived once, which makes a busy day's
  segment megabytes where this one is 829 MB.
- The macOS figures in the proposal were two to three times Linux's for the
  same reads. The container limit of task 6.4 is to be set from the
  container's own peak, not from either.


## A bound over every candle segment, per request — 2026-12-05

*Behind `speed-up-market-reads`.* galata-markets computes the tape's bound
on every candle request. Warm, through the label cache, it still `stat`ed each
segment of the scope to guard its cached label: 27,519 candle segments in
2,300 partitions. A release build on the host's own disk, against the live
tape, one BTC read of the last 25 hours:

```
                                   before        frontiers kept per partition
  bound over kind=candles, warm    75 ms         7.5 ms
  sources(24h), its bound included 95 ms         26 ms
  first bound after start          807 ms        815 ms
```

Through galata-markets' virtiofs mount the same `stat`s cost several times
more. Over it, the same 24-hour read answered in 0.08 to 0.48 s.

**What follows**: a partition's frontiers are reused while the listing cache
hands back the same listing, which it does only while the directory's
modification time is trusted. A segment replaced at its path renames into the
directory and moves that time. What is left of the warm bound is the
directory walk, one `stat` per partition.


## Merging the tape's closed receipt days of candles — 2026-12-05

*Behind `compact-tape-candles`.* Every candle partition held one segment per
receipt day, because capture's history walk re-files each old date daily: on
a copy of the live tape, 27,540 segments in 2,300 partitions. Merging each
venue's segments received before 2026-11-28 (seven days kept), in a release
build on the host's disk:

```
  merged                    11,438 segments -> 2,291, in 2,291 partitions
  rows written              2,728,471
  time                      26.5 s
  layout problems after     0
  segments after            18,393 (the merged one, and the last week's)
```

Six `/v1/candles` answers, built before and after through galata-markets'
own read, were identical: BTC and ETH 1d over a year, BTC 1h over 7 days,
HYPE 1h over a day, BTC 1m over a day, SOL 4h over 60 days. Their times fell
by 9 to 41 percent on the host's disk (BTC 1d over a year 1.07 s to 0.97 s);
these were measured without `speed-up-market-reads`, so each still carries
the old bound.

**What follows**: a partition now holds about eight segments, the merged one
and one per receipt day of the last week, instead of one more every day. The
nightly run rewrites each partition's merged segment with the day that has
just closed, about the same 26 s, under the record's hold.

## Restoring the account a merge dropped, on a copy of the record — 2026-12-05

`keep-segment-labels-through-compaction`, tasks 2.3 and 4.1. Until this change
a merge wrote its segment without the footer labels its inputs stated, and
the ledger's record has been compacted hourly since 2026-11-28. A copy of the
live ledger root taken at 16:56 UTC:

| | Segments | Stating no account | Their rows | Decoded | On disk |
|---|---|---|---|---|---|
| Hyperliquid | 9,404 | 428 | 1,021,310 | 1,940 MB | 77.6 MB |
| Derive | 270 | 137 | 12,231 | 37 MB | 1.8 MB |

Every account directory has segments that still state an account,
each directory states one fingerprint, and each alias stated is its
directory's name. The largest segment stating none is the closed day of order
updates of 829 MB decoded in one row group.

**One segment** (`cargo run --release --example wide`, in the
`rust:1.98.1-bookworm` image, arm64 Linux, peak from `VmHWM`): 800 rows of
750 KB as one row group, written by the library's own writer
(`write-one-group`), 600 MB decoded.

| `relabel` of it | |
|---|---|
| Peak resident | 45 MiB |
| Time | 0.4 s |
| Row groups | 1 before, 19 after |

**A start** (`cargo run --release --example restore-labels`, same image, one
process a venue, the copy on a bind mount):

| | Hyperliquid | Derive |
|---|---|---|
| The walk: footers read | 9,404 | 270 |
| The walk: time | 3.0 s | 0.2 s |
| Segments restored | 428 | 137 |
| The restore: time | 2.7 s | 0.4 s |
| Peak resident | 54 MiB | 19 MiB |
| Left stating no account | 0 | 0 |
| A second start: restored, time, peak | 0, 2.3 s, 5 MiB | 0, 0.1 s, 4 MiB |

Checked against the copy as it was, every segment read whole before and
after, every column hashed row by row:

- the same 9,674 segment names, and the same row count in each;
- the same rows in the same order in each;
- no segment left stating no account; each states its directory's alias and
  the fingerprint that directory's other segments stated before;
- the 9,109 segments that stated an account were not written again;
- the day of 829 MB went from 1 row group to 25, and from 32,981,729 bytes to
  31,625,851. The 565 restored segments together went from 79.4 MB on disk to
  75.9 MB;
- no temporary file was left.

**What follows.**

- The first start after the deploy adds about six seconds to the Hyperliquid
  ledger and under one to Derive's, at a peak well inside a 1G limit: what is
  held is a piece of the segment being rewritten and the row group being
  written, not the segment.
- Every later start pays the walk alone: 9,404 footers in two to three
  seconds over a bind mount, growing with the count of segments. A day adds
  several thousand until its hours are merged.
- On macOS the same start read 532 MB peak resident for 54 MiB on Linux, as
  the measurement of 2026-12-05 above found for reads.


## Derive's liquidation, deposit, withdrawal and transfer histories — 2026-12-05

`capture-liquidations-and-transfers` tasks 1.1 to 1.3. A throwaway probe, not
committed, over mainnet REST: each request once, 400 ms apart, the private
ones signed by the ledger's session key from the vault with its present
scopes. Only the shape of each answer was printed; the answers were kept
owner-only outside the repository and are restated as fixtures in
`tests/fixtures/derive_xyz/ledger/` with every identifier, address, hash and
figure replaced.

```text
request                                  answered  the answer
private/get_deposit_history              200       deposits[]: timestamp, subaccount_id, asset, amount, fee,
  {wallet} or {subaccount_id}                      batch_status, new_subaccount, is_fallback, bridge_origin{rail,
                                                   source_address, source_chain_id, source_tx_hash}, l1_sender,
                                                   l1_tx_hash, tx_hash, wallet, action_id, operation_id, batch_uuid
private/get_withdrawal_history           200       withdrawals[] (none on this wallet, so no row was seen)
private/get_erc20_transfer_history       200       transfers[]: timestamp, asset, amount, fee, is_outgoing,
                                                   from_subaccount_id, to_subaccount_id, from_wallet, to_wallet,
                                                   batch_status, operation_id, batch_uuid, tx_hash
private/get_interest_history             200       events[]: timestamp, subaccount_id, asset, interest
public/get_liquidation_history           200       auctions[] and pagination{count, num_pages}
  {subaccount_id}
private/get_liquidation_history          404       no such method
```

- **The three private histories are wallet-wide.** Asked with the wallet and
  with each of the three subaccounts, each returned the same bytes: the
  subaccount named did not narrow the answer. They take `start_timestamp` and
  `end_timestamp` in milliseconds and state no pagination.
- **The key's present scopes allow all of them.** Nothing was refused.
- **A transfer between two subaccounts of the wallet is stated twice**, once
  with `is_outgoing` true and once false, otherwise identical. The row's side
  is told by that flag, not by which subaccount was asked.
- **A deposit names the subaccount it landed in.** The wallet's first deposit
  made a new subaccount (`new_subaccount`), and a transfer thirteen minutes
  later moved it to the one that trades.
- **The liquidation history is public and unsigned, and per subaccount.**
  Omitting `subaccount_id` spans every account on the venue, so the ledger
  asks once per subaccount. It is paged (`page`, `page_size`, default 100).
- **An auction** states `auction_id` (the subaccount and the start second),
  `auction_type` (`solvent` here), `start_timestamp`, `end_timestamp`, `fee`,
  `risk_universe_id`, `subaccount_id`, `tx_hash` and `bids[]`.
- **A bid** states `timestamp`, `percent_liquidated`, `cash_received`,
  `unit_price`, `operation_id`, `bidder_id`, `tx_hash`, and
  `amounts_liquidated`: the change in each of the account's balances, keyed
  by instrument, with the cash slice under `USDC`.
- **Its PnL fields say nothing**: `realized_pnl`, `realized_pnl_excl_fees`
  and `discount_pnl` read "0" and the per-position maps are empty on every
  bid, as Derive's page says they always do. They are not a stated zero.

**1.3: the three auctions account for what the snapshots showed.** Each had
one bid, taking 10%, 37% and 18% of the subaccount.

```text
                                    auction 1     auction 2     auction 3
amounts per instrument against      equal         equal         equal, the perp
  the position changes snapshotted                              and a later call
                                                                among them
cash: cash_received + the USDC      within 0.2%   equal to      not separable: a
  slice, against the snapshots'     once the fee  the cent      perp settled in
  cash change                       is added                    the same interval
the fee                             charged at    seen alone    —
                                    the start     in the read
                                                  before the bid
```

- **What a bid does to cash** is `cash_received` plus the (negative) `USDC`
  entry of `amounts_liquidated`. The fee is not in it.
- **The fee is the auction's, charged when it opens**, minutes before the
  bid, and it is charged whether or not a bid follows.
- **Each auction ran under two minutes to six minutes** from its start to its
  bid. The snapshot five minutes apart stated `is_under_liquidation` during
  one of the three.

**What follows**: a liquidation is recorded in two parts, the auction's
opening with its fee and each bid with its share, cash and amounts, since the
venue charges and dates them apart. The realised PnL of a taking is not held.
The liquidation history costs one unsigned read per subaccount, and the
transfer histories one signed read per wallet each.

**1.4: why the projection held liquidating fills as not liquidating.** A
fill's mark is told by comparing the fingerprint of the user its answer names
with the account's own, and a payload read back from the record takes the
account's fingerprint from its segment's footer. The live record's merged
segments state no label at all (read 2026-12-05: the closed day and every
closed hour of the fills holding the marked answers), so on a read back the
account's fingerprint is empty, nothing equals it, and the mark is `false`.
The published row, made on arrival with the resolved fingerprint, was right,
which is why the watcher alerted both liquidations. This is the defect
`keep-segment-labels-through-compaction` fixes for transfers; a liquidating
fill is one more row it restores. The test
`a_liquidating_fill_read_back_after_compaction_still_liquidated_the_account`
passes on that change's tree. It could not be run against the old compaction,
whose `Compacted` the ledger no longer builds against; the failure is the one
the live segments' missing labels show.

**3.3: Hyperliquid stated no `liquidation` ledger update for either liquidation.** Read from the record on 2026-12-05: across both accounts the ledger-update answers hold sends and one withdrawal, and no update of type `liquidation`, though one account was liquidated on two days (cross margin, by market fills). The fills are the only statement of those liquidations. A liquidation row is therefore made from its fills alone and carries no notional or account value; the `liquidation` update type, seen only in an isolated-margin example, stays a ledger update with an unknown effect.

## What fills the account stream, and what the broker holds — 2026-12-05

`cap-bus-streams` tasks 1.1 and 1.2. The live broker at 17:10 UTC, read with
the bus-admin identity: the stream's info with its subjects (counts only; the
identity may not read a message). Accounts are numbered, not named.

```text
ACCOUNTS     1,753,198 messages   3,030,193,315 bytes   oldest 2026-11-28T17:10Z   63 subjects

messages   account          kinds
 956,056   paper, one       positions, orders, margin, balances: 239,014 each
 568,604   hyperliquid, A   balances, token_margin, portfolio_margin,
                            positions, margin: 108–120k each; pnl_history 45k
 161,019   hyperliquid, B   pnl_history 41k; margin, positions, balances,
                            token_margin: 29–31k each
  ~67,500  everything else  48 subjects, none over 2,500
```

- **One paper account is 55% of the stream's messages.** Each of its four
  state kinds is published about every 2.5 s for the whole week: galata-paper
  publishes all four sets of an account whenever a price it holds has moved,
  at most once a second (`Engine::publish`). Positions and margin change with
  the mark; open orders and balances mostly do not, and are published anyway.
- **Hyperliquid account A publishes each state kind about every 5.5 s**, the
  venue's 5 s push with positions marked to market: a change each time, as
  the ledger's coalescing intends (2026-11-28, "The rate published").
- The 2026-11-28 projection (0.26 GB a week) did not include a paper account
  in positions; at 3.03 GB the stream gains about 0.43 GB a day.

**The broker's own memory is not what fills its limit.** In the container at
17:11, nats-server's peak resident set (VmHWM) was 377 MiB and its current
317 MiB, while the container reported 943 MiB of its 2 GiB in use: the rest
is the guest's page cache over a 3.5 GB store, read whole at each start
("Stream state outdated, will rebuild"). A smaller store is less to rebuild
and less to cache.

## Liquidations and transfers, against the live record — 2026-12-05

`capture-liquidations-and-transfers` task 8.3. Tree `d942469`, both ledgers,
galata-markets, galata-exec, its guard, galata-risk and galata-paper
restarted together at 19:37 UTC. Counts only; no figure of the book.

- **Derive's liquidations are served.** Within seconds of the start the
  ledger recorded the three auctions of 2026-12-04/05 on one subaccount:
  three openings and three takings, 20 rows by balance.
  `/v1/accounts/{venue}/{alias}/liquidations` returns the six.
- **Derive's movements are recorded**: two deposits (`in`) and one transfer
  between two subaccounts, `out` under one and `in` under the other.
- **Hyperliquid**: the nine fills read `liquidated = true` and project two
  liquidations. All twelve ledger updates state a direction (seven sends in,
  four out, one withdrawal out).
- **The fold reports, before and after.**

  | | before | after |
  |---|---|---|
  | Derive, the liquidated subaccount: snapshot comparisons | 0 | 8,214 |
  | of which agree | 0 | 7,029 |
  | liquidations applied | not reported | 3 |
  | books equal to the venue's present positions | no (six stood at their size before the liquidations) | yes, all six |
  | Hyperliquid, both accounts: snapshot differences | 0 | 0 |
  | net transfers stated | no | yes, every account that moved anything |

- **The 1,185 Derive differences are the backfill's, and stay.** Every one
  is a snapshot between the first liquidation and this start: the liquidation
  history was received today, after those snapshots had been checked, and the
  fold folds a late row when it arrives, on a replay as on the day
  (`bound-ledger-memory`). A second start gave the same report. Snapshots
  since the start agree. A liquidation from now on is read within an events
  pass, or at once after a snapshot that states it.
- One Hyperliquid account's net transfers read incomplete: its movements'
  reach is `lost`, as its fills' is.
- **Derive requests over an hour** (task 8.5, 19:40 to 20:40 UTC): the record
  holds 82 answers received in it, eleven of each history and snapshot read
  and five subaccount listings. The transfers answer is three requests, so at
  least 104 requests, 1.7 a minute; if every answer were one request per
  subaccount it would be under 6 a minute. The venue allows 75 and the
  declared cost at these cadences is 2.2. The ledger's log names no rate
  refusal in the hour.

## galata-markets' memory, on the deployment and a copy of the projection — 2026-12-07

galata-markets (2G) stopped answering for 24 minutes and was killed (137).
Read on the deployment, from `/proc/<pid>/smaps` and `status` inside its
container, and on a copy of two accounts' snapshot projections with
`examples/history_memory.rs` (macOS peak resident, which reads high: compare
the columns, not the figures, with Linux).

**What held it.** 1.25 GiB anonymous, 17 MiB of mapped files. Fourteen
anonymous mappings of 64 MiB each, all resident: glibc's per-thread arenas.
Between answers the process crept from 1.0 to 1.4 GiB in 40 minutes; at the
top of an hour 14 blocking threads took it from 1.24 to 1.76 GiB and back to
1.06. With `MALLOC_ARENA_MAX=2` (`scripts/run-service.sh`) it starts at
26 MiB.

**What costs.** Each figure is one answer, asked by hand:

| answer | rows read | rows answered | process grew |
|---|---|---|---|
| `/v1/candles`, 8 at once, as the market update asks | — | 25 bars each | 18 MiB |
| `/v1/strategies/…?period=all`, `/v1/risk` | — | — | 0 |
| an account's fills, 24 hours | — | — | 15 MiB |
| an account's `pnl_history`, 24 hours | — | — | 61 MiB |
| an account's `positions`, 24 hours | 113,858 | 102,149 | **603 MiB, killed at 2G** |

On the copy, `accounts::join` before and after this change (the same answer
each time):

| `positions`, window | rows read | answered | before | after |
|---|---|---|---|---|
| the last 24 hours | 113,858 | 102,149 | 555 MB | 542 MB |
| the last 2 hours | 12,415 | 10,850 | 70 MB | 67 MB |
| 2 hours, a day ago | 113,858 | 0 | 477 MB | 81 MB |
| `position_state`, 2 hours a day ago (the watcher's read) | 4,650 | 120 | 33 MB | 20 MB |

- **A row as JSON costs many times its columns.** A history reads every
  segment from its window's start, so a narrow window on a snapshot kind made
  JSON of a day of snapshots and kept a few. `join` now makes JSON of the
  window's rows only, and refuses on the projection's count first.
- **A day of one account's positions is itself 102,149 rows**, and the row
  limit (200,000) allows it: no client asks for it, and this change does not
  make it small.
- **Gap fills were held for good.** `fill::FillCache` kept every span
  declared since the start, each up to `FILL_CAP` (500,000) events; it now
  keeps the newest `FILLS_HELD` (8). Whether fills were what the
  deployment held is not established: it was not measurable from outside the
  process.

## Files the host holds for capture, and what staging costs — 2026-12-09

**The host's vnode table, not the file limits, is what ran out.** On this
Mac each container is a VM (Apple `container` 1.7.1), and the host holds one
open file, so one vnode, for every shared-folder file a VM has written, read
or listed. A file deleted by the same VM is released; one deleted by another
VM stays held until the holding VM stops. Measured across one compaction:

```
  flows' compact-the-archive, 12:20 UTC
    capture-hyperliquid, held and deleted     5,697  ->  11,381    (+5,684)
    flows, held in all                        27,962  ->  22,693   (deleted: 3)
  kern.maxvnodes 263,168, kern.num_vnodes 263,168: full
  "Too many open files in system" in capture, the ledger, paper and a
  host-side script within the same minutes
```

`flush_secs = 2` is the source: about 7,000 archive files an hour per venue
(see the flush note above), each held in capture's VM once flows' hourly
compaction removed it. Moving compaction into capture would move the held
files to flows, which reads the same files for the tape.

**Staging** (`stage-capture-segments-in-its-volume`) keeps the two-second
crash window in a volume of capture's own and sends the archive one merged
segment per partition per `promote_secs`. One promotion of 300 s of a
Hyperliquid-shaped load, release build, this Mac:

```
  8 partitions x 150 flushes x 10 rows of 100 bytes
  12,000 rows, 1,736,255 staged bytes, 1,200 staged segments
  -> 8 archive segments in 283 ms
```

Well under a flush interval, so promotion runs on capture's loop.

## Derive's risk universes, RWA instruments and their hours — 2026-12-09

`add-derive-algo-execution` task 1.1. Public REST only, mainnet, each request
once: `public/get_all_currencies`, `public/get_all_instruments` per currency
and type, and `public/get_trade_history` per currency and type over
2026-12-02 to 2026-12-09. The venue's answers for one perpetual and one
active option per underlying, and each currency's managers, are kept in
`tests/fixtures/derive_xyz/venue_facts/`. Public trades name other traders'
wallets and subaccounts, so only counts are restated here.

**Risk universes are four, and each currency names its managers.**
`get_all_currencies` gives `managers[]: {risk_universe_id,
risk_universe_name, sm, pm}`. The universe is a property of the currency,
and every instrument repeats it as `risk_universe_id`:

```text
  universe       id  standard  portfolio  options/perps on
  PRIME           1     1          5      BTC, ETH
  MIDCAP          2     2          6      HYPE
  ALT             3     3          7      SOL, ADA, XRP, ...
  RWA             4     4          8      NVDA, US500, US100, WTI, XAUT, ANT
  FALLBACK        0     0          -      (USDC only)
```

So "crypto" is three universes, not one, and RWA has a portfolio manager.
Collateral currencies (USDC, ETH, wrapped BTC and others) list a manager in
several universes; an option or perpetual's underlying lists one.

**No RWA name carries a risk-universe suffix.** Of every non-expired
instrument on BTC and the six RWA underlyings (about 2,400), none has a fifth
name part; the universe is read from `risk_universe_id`.

**What an instrument states** (`get_all_instruments`): `tick_size`,
`amount_step`, `minimum_amount`, `maximum_amount`, `quote_currency` (USDC for
all), `base_asset_address` and `base_asset_sub_id` (an option's sub id
differs per option, a perpetual's is 0), fee rates and `base_fee`,
`risk_universe_id`, `scheduled_activation`/`scheduled_deactivation`,
`is_active`, and `option_details{index, expiry, strike, option_type}` or
`perp_details{index, ...}`. **No field states trading hours.**

```text
  underlying  option tick  option step / min   perp tick  perp step / min  option expiry (UTC)
  BTC         1            0.00001 / 0.01      0.1        0.0001 / 0.01    08:00
  NVDA        0.01         1 / 1               0.01       0.001 / 0.1      21:00
  US500       0.1          0.01 / 0.1          0.01       0.001 / 0.1      21:00
  US100       0.1          0.01 / 0.1          0.01       0.001 / 0.1      21:00
  WTI         0.01         1 / 10              0.001      0.001 / 0.1      19:30
  XAUT        0.1          0.01 / 0.1          0.01       0.001 / 0.1      08:00
  ANT         0.01         1 / 1               0.01       0.001 / 0.1      21:00
```

**RWA order books trade around the clock.** The venue's RWA page describes
23/5 markets (Sunday 17:00 to Friday 16:00 ET, closed 16:00–17:00 ET Monday
to Thursday). Its books do not close. Public trades over one week, by when
they fell in New York time:

```text
                  in the 23/5 session   daily 16-17 ET   Fri 16:00 - Sun 17:00 ET
  NVDA options          1,436                  70               428
  NVDA-PERP             7,296 *               162             2,562 *
  US500 options           474                  10                78
  US500-PERP            1,778                 122               470
  WTI options             174                   8                32
  WTI-PERP              2,070                  20               298
  XAUT options            900                  32               640
  XAUT-PERP             3,596                  24             2,260
  * first 12,000 trades of the week; the rest were not read
```

The index moves while the home market is shut: over Saturday and Sunday,
2026-12-05 and -06, the NVDA-USD index the trades carry spanned about 8%,
priced every few minutes. Galata's `hours: "continuous"` for every Derive
instrument is therefore what the venue does. The 23/5 schedule describes the
underlying's home market and its settlement fixings, not when Derive matches.

## How soon a Derive fill reaches the ledger — 2026-12-09

`add-derive-algo-execution` task 1.2, for design D11. Every fill the ledger
holds for one Derive subaccount since 2026-11-29: 21 fills, options and the
perpetual, read through galata-markets' fills answer. For each, the ledger's
receipt (`recv_micros`) less the venue's trade time (`at_micros`):

```text
  fills       21
  median      0.40 s
  80th pct    0.53 s
  worst       1.29 s
  best        0.14 s
```

Publication on `accounts.derive-xyz.*` follows the receipt on the same host
and was not timed separately. Half a second is well inside what a hedge that
reprices at most once a minute needs, so the strategy window can fold the
ledger's stream as it does for Hyperliquid and no second fill path is needed.

## Derive's order path, probed on mainnet — 2026-12-09

`add-derive-algo-execution` task 6.1 (design D5, D12).
`crates/galata-exec/examples/derive_probe.rs`, run by hand on a new PRIME
portfolio subaccount with ETH-PERP, each step with the owner's go-ahead.
Three session keys, registered by the owner and limited to the two new
subaccounts: the exec key, the guard key and a short-lived probe key. Every
order was the venue's minimum size and post-only at the lowest price the
venue takes, which cannot fill, except the MMP step's one taker trade and
the trade that closed it. The venue's answers are kept in
`crates/galata-datawatch/tests/fixtures/derive_xyz/venue_facts/probe_*.json`,
with no id, address, signature, price or size.

| Fact | Measured |
|---|---|
| An order signed by `derive_sign` (design D4) | `private/order_debug` computed the same action hash, encoded data, data hash and typed-data hash, naming the exec key as signer. Placed, it was accepted, resting `open` with its label and `mmp: true`. |
| The nonce | Must be a decimal string. A JSON number is refused: -32602, "expected a nonce as a decimal string" (`probe_refusals.json`). |
| The price band | The lowest accepted ETH-PERP buy (`minp` on the ticker) was about 2% under the index. A post-only order far from mid is not available. |
| `private/replace` | The new order rests with the same label; the old one is `cancelled`. |
| An MMP order signed for 30 s | Gone from open orders after 26 s, and `private/get_order` then answers 11006 "Does not exist". |
| A cancelled or expired MMP order | **Absent from the venue's record**: `private/get_order_history` for the day lists the two cancelled non-MMP orders and the two filled orders, and none of the eight cancelled or lapsed MMP ones (`probe_orders.json`). |
| `cancel_all` with the guard's key | Cancelled the order the exec key had placed. |
| The exec key on a subaccount it is not limited to | Refused, 14020 "The X-DeriveWallet header does not match the requested subaccount_id or wallet"; nothing rested. |
| Turning on cancel-on-disconnect with a key limited to two subaccounts | Refused, 14031 "cancel on disconnect requires a session key scoped for all subaccounts". Off, an MMP and a non-MMP order both stayed open after their socket closed. |
| An MMP amount limit below one taker fill | Not tripped: after a minimum-size taker buy on an MMP order, `private/get_mmp_config` stated the currency not frozen, and a further MMP order was accepted (`probe_trades.json`: both trades `taker`). |
| Reading MMP with the exec key (2026-12-10) | `private/get_mmp_config` answers galata-exec's own key: one row per currency set, `{currency, is_frozen, mmp_amount_limit, mmp_delta_limit, mmp_interval, mmp_frozen_time, mmp_unfreeze_time}`, and no row for a currency never set. A subaccount's universe is `risk_universe_id` in `private/get_subaccount`, read with the same key. |

**What follows**:

- **The signature's expiry is the order's deadline** (design D5): the venue
  removes the order without galata-exec. Cancel-on-disconnect is not used.
  It would need a key spanning every subaccount, which design D3 forbids.
- **galata-exec cannot learn a lapse from order history**: an MMP order
  that lapses or is cancelled leaves no record there. It learns it from open
  orders and from `private/get_order` answering 11006. The ledger's order
  updates, which come from the same history, never name such an order.
- **MMP's trip is unproven.** A taker fill does not count toward it, so a
  hedge sent as a taker does not trip it either. galata's own net-delta and
  greek limits are the cap that does not depend on the venue.

## The signal readers in Rust, against galata-research — 2026-12-12

`add-signal-tape-readers`: `crates/galata-signals` reads trades, quotes,
funding and marks by galata-research's rules, and is held to it with no
tolerance. Measured on the development Mac, on scratch copies of its tape
(`scripts/make-scratch-root.sh`), galata-research at 187c56b (the pin).

**The conversion.** polars reads an 18-place decimal as the stored integer
converted to a double, divided by 10^18. That is not always the nearest
double: of 20,006 values of up to 27 digits, 5,330 differed from the nearest
in the last bit, and none differed from integer-over-10^18. The Rust readers
do the same, as `bars.rs` already did.

**The readers, one whole day each** (quotes, funding and marks on
2026-12-10, trades on 2026-11-18, the newest whole day of trades that tape
holds). Equality is `tests/recorded.rs`, every double by its bits. Time and
peak are `examples/read_day.rs`, one read per process, in the
`rust:1.98.1-bookworm` image (arm64 Linux, 4 CPUs), the peak from `VmHWM`:

| Read | Rows | Differing fields | Rust read | Peak |
|---|---|---|---|---|
| trades | 1,060,774 | none | 1.5 s | 0.51 GB |
| quotes | 12,938,777 | none | 5.8 s | 5.19 GB |
| settled funding | 513,019 | none | 0.8 s | 0.45 GB |
| live funding | 2,328,550 | none | 0.5 s | 0.49 GB |
| live funding, collapsed | 257,591 | none | 0.5 s | 0.40 GB |
| marks | 2,328,550 | none | 1.1 s | 1.68 GB |
| marks, collapsed | 1,577,649 | none | 1.1 s | 1.46 GB |

**A whole day of quotes costs 5.2 GB to read**, about 400 bytes a row at the
peak, where the day is now 12.9 million rows: ten times the 1.2 million of
2026-09-25 that the readers' notes carried. A calculator that needs a day of
quotes has to read it by the hour, or the reader has to hand rows on without
holding them all; that is for the slice that ports such a calculator, and
nothing reads quotes through this reader yet. On macOS the equality test,
holding galata-research's rows beside its own, peaked at 8.1 GB as macOS
reports it.

**The two writers of the covariance** (`galata-signals-compare varcov
--horizons 30m,1d,1w`, tolerance 1e-12 relative, each on a copy of the whole
candle history ending with the day before the instant):

| Candles through | Instant | Rows, Python / Rust | Matched | Largest difference | Verdict |
|---|---|---|---|---|---|
| 2026-12-04 | 2026-12-05 00:15 UTC | 2,001 / 2,001 | 2,001 | 1.7e-14 | agree |
| 2026-12-04, with the stored signals | 2026-12-05 00:15 UTC | 1,035 / 1,035 | 1,035 | 1.7e-14 | agree |
| 2026-12-10 | 2026-12-11 00:15 UTC | 2,001 / 1,999 | 1,932 | 9.1e-15 | differ, at 30m only |

- **On 2026-12-04 they agree at all three horizons**: 30m for its seven
  instruments and 1d for 30, both at 2026-12-05 00:00, and 1w absent for
  the same reason word for word ("the first origin has 4 joint returns,
  under the warm-up 33"). No row on one side only, no field outside the
  tolerance. With the stored signals copied too, both said 1w had nothing
  new since 2026-11-30 and the other two agreed again.
- **A second run changes nothing.** On the copy with stored signals the
  second report was byte for byte the first, and no file under the copy's
  `kind=` folders was written: the only new files were the two hand-offs
  under `compare/` and the empty `.compact.lock` a reader makes.
- **On 2026-12-10 they differ at 30m, and it is the rule, not the
  arithmetic.** CL did not trade in two of the last thirty minutes, so it
  has no 30m bar closing at 00:00 and the joint sample ends at 23:30.
  `galata-quant-signals` writes the horizon absent at 00:00, naming CL, as
  `covariance-signals` requires. `py/signals` writes figures at 23:30
  instead: 69 rows against 67 absent ones, and no key in common. 1d agreed
  and 1w was the same refusal, word for word (1,932 rows). The same
  comparison a second time gave the same report.
- **So `py/signals`' `varcov` is an oracle for 30m only at an instant when
  every instrument of its universe traded the whole newest half hour.** It
  has not written these horizons since 2026-12-01 and never got the rule
  for a half hour one of them missed. Of the last 20 days' final half hours,
  five were whole for all seven (11-25, 11-27, 11-29, 12-01, 12-04).
- **The instant must be later than the copy's last bar.**
  `galata-quant-signals` reads to the end of the tape it is given, and
  `--now` only stamps its rows. A first run at 2026-12-12 00:15 on a copy
  reaching 03:30 that day compared a Rust run at 03:30 with a Python run at
  20:00 the day before, and is not counted above.

## Ten signal calculators in Rust, against `py/signals` — 2026-12-12

`port-ten-signals-to-rust`: `galata-quant-signals` computes `macro`, `carry`,
`basis`, `cascade`, `activity`, `moments`, `jumps`, `liquidity`, `flow` and
`leadlag`. Each was held to its Python calculator with
`galata-signals-compare`, a period at a time
(`scripts/compare-signal-span.sh`), on scratch copies of the development
Mac's tape; `py/signals` at galata-research 187c56b (the pin), the arithmetic
from galata-quant 0.6.0. Neither writer commits in a comparison.

**The bound.** The jobs lane's container is declared 12G
(`config/containers.conf.example`, `flows`); the development Mac's own file
gives it 20G. The bound of design D7 is half the smaller: **6 GB** for one
calculator's peak. No jobs lane was running on the development Mac on this
day, so the declared figure was not checked against a running container.

**The spans** (tolerance 1e-12 relative, no floor, unless said):

| Signal | Periods | Agreed | Rows matched | Largest difference |
|---|---|---|---|---|
| macro | 25 three-hour ends, 2026-12-03 00:00 to 12-06 00:00 | 25 | 500 | 0 |
| carry | 73 hour ends, the same three days | 73 | 19,242 | 4.5e-13 |
| basis | the same 73 | 73 | 13,071 | 8.8e-13 |
| cascade | the same 73 | 73 | 12,558 | 0 |
| leadlag | the same 73 | 45; 73 with a floor of 1e-12 | 13,951 | 6.0e-11; 9.1e-13 beside the floor |
| moments | 7 day ends, 2026-11-30 to 12-06 | 7 | 690 | 1.6e-13 |
| jumps | 3 copies, candles through 12-04, 12-05 (a Saturday) and 12-09, each at 00:15 the next day | 3 | 220, 220, 270 | 8.3e-16 |
| activity | 70 hour ends, 2026-11-16 22:00 to 11-19 19:00 | 70 | 5,040 | 1.5e-14 |
| liquidity | the same 70 | 70 | 5,040 | 7.2e-14 |
| flow | the same 70; 6 had no rows from either writer | 58 of 64; 64 with a floor of 1e-12 | 4,032 | 1.6e-8; 8.5e-13 beside the floor |

Thursday 2026-12-03 to Sunday 12-06 is the span of design D4: weekday and
weekend hours, the Globex close on Friday and the daily break.

- **`activity`, `liquidity` and `flow` were not compared over that span,
  because this tape has no trades in it.** The development Mac's tape holds
  trades from 2026-11-16 21:00 to 11-19 19:00 and none since. The three
  were compared over every whole hour of trades it holds: 70 hours, Monday
  evening to Thursday evening, with no weekend hour and no Friday close.
  Past 19:00 on the 19th both writers refuse the hour as not yet whole, in
  the same words. `activity`'s weekend bucket is held by its unit tests
  only.
- **Six hours of `flow` had nothing from either writer** (2026-11-18 02:00
  to 07:00): the tape holds neither quotes nor trades there, and both said
  "0 instruments".
- **Three measures differ in the last bits, and it is cancellation, not a
  formula.** `leadlag`'s `block_asymmetry` (the correlation at +1 ms less
  the one at −1 ms), and `flow`'s `trade_r2` (one less a ratio of sums) and
  `queue_imbalance_twa` (signed sizes that cancel) are each a difference of
  two numbers near in size. The two operands agree to a bit or two (sums
  taken in a different order), and the small difference keeps that absolute
  error: 35 `block_asymmetry` rows of 13,951 were outside 1e-12, the worst
  at 6.0e-11 on a value of 1e-4, and 6 rows of `flow`, the worst a
  `trade_r2` of 2.862945680526252e-8 against 2.862945724935173e-8, 4.4e-16
  apart. Every other measure of both signals agreed without a floor. With
  `--floor 1e-12` both spans agree, the report counting 35 and 6 pairs
  decided by it. Design D4 allowed a floor for a figure under 1e-12 in
  magnitude; these are larger. **The owner allowed the floor of 1e-12 for
  these three measures on 2026-12-12** (the design is amended), and both
  signals changed writer with it.
- **`jumps` on the candle history through 2026-12-12 10:35** agreed as
  well (270 rows, 6.2e-16).

**A mark the venue timed is read by its receipt.** Derive stamps its marks
and Hyperliquid does not. `py/signals` reads the dataset by receipt
whatever the venue said; the first Rust `basis` and `cascade` took only
rows without a venue time, and wrote 24 instruments where Python wrote 32
(the Derive ones missing). `marks::received` now reads by receipt alone.

**What the spans crossed** (the Rust calculator alone over the same
periods, its absent rows counted by reason):

| Signal | Absent rows of all | The cases the span crossed |
|---|---|---|
| macro | 100 of 500 | a class with no oracle print in the 15 minutes before one of its three instants (equities, bonds and usd, out of session) |
| carry | 16,667 of 19,242 | settled funding under 90% of a window, with and without any settlement on the tape; under 60 covered days for the z; no live rate in the hour before |
| basis | 4,672 of 13,071 | marks under 48 of 60 minutes; an hour in the internal session (81 rows, a z withheld by name); under 72 stored hours; and z figures taken against the hours `py/signals` stored |
| moments | 139 of 690 | a day under 50 returns, for an instrument that never closes (15) and for one counted in its external session only (6); a week under 4 days; 105 rows of session instruments |
| leadlag | 1,295 of 13,951 | a follower under 300 updates in the hour; 266 rows flagged on the grid's edge, 6,132 within one block, 4,067 indistinct |
| flow | 71 of 4,032 | a fit under 100 buckets, of the book's imbalance (20) and of the trades' (31) |
| liquidity | 1,062 of 5,040 | valid quotes under 48 of 60 minutes; an hour with no trades; **`spread_z_7d` absent in every row** |
| activity | 2,745 of 5,040 | an hour with no trades; under 100 trades in the day before; **every z and `volume_pct` absent** |

**`activity`'s four baseline figures and `liquidity`'s `spread_z_7d` were
never compared as numbers.** This tape's stored signals begin on
2026-11-19, the day its trades end, so in every hour compared both writers
wrote those figures absent, for the same reason in the same words. Their
arithmetic is held by unit tests alone, as is `activity`'s weekend bucket.
A tape with trades and the weeks of stored hours before them (production's)
would close this.

**The owner accepted this as a stated departure on 2026-12-12**: `activity`
and `liquidity` changed writer on the 70 hours above. Owed at the production
deploy: the first day of Rust rows read against the day before for
`activity`'s `volume_z`, `count_z`, `size_z` and `volume_pct`, its weekend bucket,
and `liquidity`'s `spread_z_7d`. The same deploy carries the image build and
the lane's run time and peak, which were not taken on the development Mac:
it runs no jobs lane and holds no trades since 2026-11-19.

**One hour of quotes** (task 7.1; `examples/read_day.rs <tape> quotes <day>
<hour> [<ticker>]`, one read per process, the `rust:1.98.1-bookworm` image,
arm64 Linux, 4 CPUs, peak from `VmHWM`):

| Read | Rows | Time | Peak |
|---|---|---|---|
| quotes, 2026-12-05 14:00, every instrument | 351,760 | 0.3 s | 0.24 GB |
| the same hour, BTC | 42,314 | 0.2 s | 0.15 GB |
| the same hour, ETH | 41,663 | 0.2 s | 0.15 GB |
| quotes, 2026-11-18 14:00, every instrument | 232,329 | 0.2 s | 0.14 GB |
| the same hour, BTC | 35,580 | 0.1 s | 0.08 GB |
| trades, 2026-11-18, the whole day | 1,060,774 | 1.1 s | 0.51 GB |
| trades, 2026-11-18 14:00 | 134,239 | 0.2 s | 0.08 GB |

An hour of every instrument's quotes is a twenty-fifth of the bound, and an
instrument at a time saves a third of it. **So `liquidity`, `flow` and
`leadlag` read their hour once, for every instrument, and group it in
memory**; none reads quotes for more than its hour and the minute before.

**Each calculator's peak** (the same image; one run per process with
`--out`, so nothing is committed; the peak is the kernel's own for the
process, `ru_maxrss` from `wait4`, the figure `VmHWM` reports):

| Calculator | Period | Rows | Time | Peak |
|---|---|---|---|---|
| macro | 3 h to 2026-12-05 09:00 | 20 | 1.5 s | 0.37 GB |
| carry | 1 h to 2026-12-05 09:00 | 279 | 16.3 s | 0.48 GB |
| basis | the same hour | 195 | 2.2 s | 0.57 GB |
| cascade | the same hour | 186 | 1.8 s | 0.78 GB |
| leadlag | the same hour | 210 | 1.4 s | 0.16 GB |
| activity | 1 h to 2026-11-18 09:00 | 72 | 3.1 s | 0.53 GB |
| liquidity | the same hour | 72 | 3.4 s | 0.56 GB |
| flow | the same hour | 63 | 2.0 s | 0.11 GB |
| moments | the day to 2026-12-05 | 110 | 10.7 s | 0.16 GB |
| jumps | bars through 2026-12-12 10:35 | 270 | 47.4 s | 0.17 GB |
| varcov, for scale | the same bars | 1,999 | 90.7 s | 0.18 GB |

**Every calculator is under an eighth of the bound.** `cascade`'s 0.78 GB
is one day's partition of marks while it is folded to minutes: the 26 hours
it judges against span two partitions and are never held together. The
session calendar's tests pass in the same image (New York's time zone
resolves there, and the binary carries its own copy of the database).

## Whether the stream's last candle message is the bar — 2026-12-12

*The development tape, Hyperliquid 1m candles, bars opening 2026-12-02 00:00
to 2026-12-11 00:00 UTC, 30 instruments. Read only, no request to the venue.
Read to decide whether capture may close a bar from the stream when the next
bar's first message arrives (`resume-walk-and-report-capture-weight`, where it was first proposed).*

Per bar, the row the stream sent last against the final row the settle
fetched, on open, high, low, close, volume and trade count. The tape names no
channel, so a row is taken as the stream's where no other row of its ticker
shares its receipt and it was received within two minutes of the bar's open,
and as fetched where it is final, shares its receipt with another bar (a
page) and was received after the close. Bars within two minutes of a
recorded candle gap are left out (1,000 bars).

```sql
-- rows: venue = 'hyperliquid', "interval" = '1m', the nine days above, with
--       page = count(*) over (partition by ticker, recv_micros)
-- stream : arg_max((o,h,l,c,v,n), (recv_micros, stream_seq))
--          where page = 1 and recv_micros < at_micros + 120 s
-- fetched: arg_max((o,h,l,c,v,n), recv_micros)
--          where page >= 2 and is_final and recv_micros >= at_micros + 60 s
-- compared: stream join fetched using (ticker, at_micros), less the gap bars
```

- **It is not the bar.** Of 236,953 bars compared, 228,281 agree on all six
  values and **8,672 differ (3.7%)**. Every one of the 8,672 differs in
  volume and in trade count; 6,249 (2.6% of all) differ in the close, 600 in
  the low, 535 in the high, none in the open.
- **The busier the market, the worse.** BTC 3,072 of 12,862 (23.9%), HYPE
  1,214 of 12,861 (9.4%), ANT 819 of 12,864, ETH 758 of 12,861, NVDA 538 of
  12,868; GOLD 70 of 12,759; DYDX and 30Y none of 310 and 101.
- **What is missing is the end of the minute.** Where a bar differs, the
  stream's last row was received a median 0.04 s before the close (quartiles
  -0.15 s, 0.59 s; a negative figure is after the close). Where it agrees,
  2.1 s before. The fetched bar always holds more trades: the venue does not
  send the bar's last update, and a row received just after the close can
  still be short.
- **The size**: the volume missing is a median 0.19% of the bar's, 1.3% at
  the upper quartile and 17% at the 95th percentile.
- **28 bars were fetched in more than one version**, of 298,974 fetched:
  the venue's own bar differed between two pages.

2026-12-12: **the stream close is not built.** Design D1 asked for agreement
on every bar outside reconnects; 3.7% disagree and a quarter of BTC's. Groups
2, 3 and 4 of that proposal were dropped. The settle stays the
only way a bar becomes final, at `settle_secs`.

**How each reader chooses between two rows of one bar** (task 1.3), read at
`76d4181`:

- galata-markets' bars (`tape/bars.rs`): the row received last.
- `galata-derive` (`derive/mod.rs`, `returns`): among final rows received at
  or after the bar's close, the one received last.
- `galata-signals` and `py/signals` through galata-research
  (`galata-signals/src/bars.rs`): the latest receipt, by `recv_micros` then
  `stream_seq`; **and a bar counts as closed once a later bar of its series
  exists anywhere in the record**, or once a receipt arrived at or after its
  close.

So the signal readers already close a bar from the stream, by the rule
measured above. Between a bar's close and its settle, up to `settle_secs`
later, they read the stream's last row: its close differs from the venue's
in 2.6% of bars, and its volume in 3.7%. The settle's row then replaces it.
Nothing in this change alters that; it is stated because it was not known.

## What the boot's read of the record costs — 2026-12-12

`resume-walk-and-report-capture-weight` reads the record's fetched candle
pages at boot to find, per instrument and walked width, the newest closed bar
held. Timed on the development record (`var/archive`, 20 MB of candles a
day), release build, read-only, "now" set to the record's last receipt, four
instruments at 1h, 4h and 1d:

| Read | Pairs found | Took |
|---|---|---|
| every pair held | 12 of 12 | 0.13 s |
| one pair never held, so the whole 7-day lookback is read | 12 of 13 | 2.5 s |

The newest bars found were the last closed hour, the last closed 4h bar and
the day that closed at the previous midnight, which is what the settle
fetches while capture runs. The read runs before the stream connects. The
weight of a boot before and after the change is measured once it is deployed
(the change's task 4.3).

## `realvol` in Rust, against `py/signals` — 2026-12-12

`port-realvol-to-rust`: `galata-quant-signals realvol` computes the last
signal `py/signals` wrote. The arithmetic is galata-quant 0.7.0
(`realized`, `matrix::least_squares`, `har`); `py/signals` at galata-research
187c56b (the pin). Compared a day at a time with `galata-signals-compare`
(`scripts/compare-signal-span.sh`) on a scratch copy of the development
Mac's tape; neither writer commits in a comparison.

**The span.** Seven day ends, 2026-11-30 to 12-06, each computed at
2026-12-12 12:00 UTC. 30 instruments and 210 rows a day, 1,470 rows in all:
on the last day 23 instruments with every measure, 2 with too few whole days
(all seven absent, with the count) and 5 whose day to the asof is not whole
(all seven absent). The three cases of design D4 are on the tape as it is.
No row of the span carries a filtered forecast on either side, and `params`
agreed on every row, so there was no row whose `filtered` differed.

**How well the regressions are determined**
(`cargo run --release -p galata-signals --example realvol_condition`).
19,520 designs were fitted over the seven days (61 origins at two horizons
for each instrument with enough days). The largest condition number:

| | Largest |
|---|---|
| The design as it is | 6.98e7 |
| Each column scaled to unit length | 18.5 |

The unscaled number is units: an intercept of 1 beside a variance near 1e-4.
By design D2 the fitted tolerance is 100 × 18.5 × 2.2e-16 = 4.1e-13, raised
to its floor of **1e-12**.

**What the two writers gave.**

| Measures | Tolerance | Rows | Largest difference |
|---|---|---|---|
| `rv_sigma_1d`, `vol_term`, `qlike_naive`, `qlike_mean30`; every `n_eff` and `params` | 1e-12 | all agree | 6.6e-16 |
| `sigma_1d`, `sigma_7d`, `qlike_harq` | 1e-12 | 16 of 630 differ | 3.7e-12 |
| the same three | 1e-10 | all agree | 3.7e-12 |

The 16 rows are `qlike_harq` of DYDX (4 days) and LTC (7 days) and
`sigma_1d` of SP500 (5 days), between 1.0e-12 and 3.7e-12 apart.

**Which writer the difference belongs to.** For each of the 16, the same
regressions were solved in exact rational arithmetic from the same doubles
(the normal equations over `fractions.Fraction`, the filter applied, the
60-day mean summed without rounding):

| | Furthest from the exact answer |
|---|---|
| Python (`numpy.linalg.lstsq`, an SVD of the design as it is) | 3.7e-12 |
| Rust (pivoted Householder QR) | 2.6e-15 |

The whole difference is the Python solver's rounding. An SVD's error follows
the condition number of the matrix it is given, 6.98e7 here, and
6.98e7 × 2.2e-16 = 1.5e-8 bounds it; a Householder QR's error does not
depend on how the columns are scaled, which is why the scaled number
describes the Rust side and not the pair. The scaled rule of D2 was fixed
from galata-quant's synthetic fixtures, where the two differed by 5.5e-14;
on the recorded tape Python's side is 70 times worse than that.

**The tolerance the switch was made at.** D2 was amended on 2026-12-12, with
the owner's approval, to hold the fitted measures to 1e-10: 27 times the
largest difference found, a hundredth of the 1e-8 at which the port would
have stopped. The closed-form measures stay at 1e-12. The span agrees at
both: 7 of 7 days, 1,470 rows.

**The cursor and a named day**, on a second copy, which commits:

| Run | Said | Status |
|---|---|---|
| no `--asof` | 30 instruments for the day to 2026-12-12, 210 rows committed | 0 |
| again an hour later | nothing new since 2026-12-12 | 3 |
| `--asof 2026-12-10T10:00:00Z` | not the end of a 1440-minute period | 2 |
| `--asof 2026-12-20T00:00:00Z` | after the latest period the tape holds whole | 2 |
| `--asof 2026-12-05T00:00:00Z`, stored | nothing new | 3 |
| the same with `--redo` | 210 rows committed beside the 168 stored on the day | 0 |

**What a run costs.** In the lane's image built from this branch
(`galata-flows`, Linux, 4 CPUs, 20G declared), on a scratch copy mounted from
the Mac, one day, three runs, one process each, `VmHWM` read from
`/proc/<pid>/status`:

| Run | Peak resident memory | Time |
|---|---|---|
| 1 | 150 MB | 30.1 s |
| 2 | 151 MB | 27.1 s |
| 3 | 150 MB | 28.1 s |

The same run on macOS from the local disk takes 5 s: the time in the
container is the read of every 1h candle since 2020 through the shared
folder, not the 122 regressions an instrument is fitted.

**The Python side's commit.** The comparison ran `py/signals` with
galata-research 187c56b; this branch pins 3547006. Between the two,
`timeseries.py` differs in the words of two error messages and
`models/vol.py` not at all, so the oracle's arithmetic is the pin's.

## The fitted horizons' joint samples, and the re-run's frozen spans — 2026-12-13

`port-fitted-covariance-to-rust` tasks 1.2 and 1.3.

**The spans the addendum re-runs are still held as registered.**
- galata-research's reference store holds Binance USDⓈ-M BTCUSDT and
  ETHUSDT 1m klines for each of the 2,462 days from 2020-01-01 to
  2026-09-27: 3,545,280 bars each, 1,440 a day, none missing. These are the
  data of `vol-study-long-history.md` and its 1h addendum.
- `correlation-models.md`'s sample, rebuilt by its driver's own cell from
  the record (`gr.market.candles` of BTC, ETH and HYPE at 4h through
  `mask_gaps`, closes to 2026-09-28): 3,969 joint returns from
  2024-12-05 12:00, the split at 2025-11-01 04:00, as the driver asserts.

**Every instrument together never reaches `min_obs`.** Joint returns on a
scratch copy of the development Mac's candles, newest closes 2026-12-13
(5m from 1m bars, which this tape holds from 2026-11-13):

```text
horizon   instruments   joint returns   cut by
5m        27            0               DYDX's first return, 2026-12-07
1h        30            89              ANT's, 2026-10-26
4h        30            121             ANT's
```

So, as at 30m (2026-11-29), each fitted horizon needs its universe
declared. Candidates, same copy:

```text
                         5m       1h       4h
30m's seven              4,404    5,635    2,044   (cut by NVDA, HYPE, CL)
BTC, ETH, HYPE           7,880    5,635    4,427
the seven and SILVER     3,947    5,635    2,044
nine crypto perps           10    5,039    4,427
```

**The owner chose 30m's seven for 5m, 1h and 4h** (BTC, ETH, HYPE, CL,
XYZ100, GOLD, NVDA), on 2026-12-13. Every horizon then clears 500 several
times over. 4h's sample starts at CL's first 4h bar, 2026-01-06.

## The fitted horizons in Rust, against `py/signals` — 2026-12-13

`port-fitted-covariance-to-rust` task 5.1. Three copies of the development
Mac's candles, each cut at the end of a weekday (2026-12-08, -09, -10:
every bar to 24:00 UTC), and `galata-signals-compare varcov --reported`
at 23:59 that day, both writers declaring the fitted horizons as the switch
commits them (GARCH-t, CCC, the seven instruments; 5m and 1h
deseasonalised). On 2026-12-08 5m is left out: CL had no 5m bar at the
newest close, so the Rust writer states it absent there and `py/signals`
writes the close before (the rule the EWMA horizons share). A fourth run
on the 2026-12-10 copy declared `min_obs = 100000`, so every fitted horizon
is refused.

**Held exactly, and so held.**

```text
cut          horizons     rows (each side)   keys, reasons, spans, model, params' words   turbulence
2026-12-10   5m, 1h, 4h   450                identical                                    1.1e-15
2026-12-09   5m, 1h, 4h   429                identical                                    8.6e-16
2026-12-08   1h, 4h       300                identical                                    1.1e-15
2026-12-10   refused      387                identical (each absent reason word for word) 1.1e-15
```

**The fitted figures, reported.** Each instrument's next-bar variance,
relative difference between the two writers:

```text
                 2026-12-10              2026-12-09              2026-12-08
                 5m      1h      4h      5m      1h      4h      1h      4h
BTC              5e-6    2e-6    1e-6    2.5e-5  1e-6    1e-6    2e-6    8e-6
CL               0.089   3e-6    1.2e-5  0.25    2e-6    1e-6    1e-6    1.1e-5
ETH              0       0       1e-5    5e-5    9e-6    3e-6    1.2e-5  1.3e-5
GOLD             0.13    5e-6    4e-6    0.54    0.042   0       1.3e-5  1.1e-5
HYPE             2.2e-5  3e-6    0       3e-6    0       1.1e-5  3e-6    2e-6
NVDA             2e-6    2e-6    5e-6    2e-6    9e-6    3e-6    3e-6    1.4e-5
XYZ100           0.027   0.088   2.2e-5  0.25    0       3.8e-5  3e-6    3e-5
```

(4h under GJR-t, before the switch made it GARCH-t; under GARCH-t and
galata-quant 0.8.1 the largest 4h difference over the three days is
3.6e-5.) Where they differ by more than 1e-4, galata-quant's fit is the
higher likelihood, by 52 to 202: arch stopped short of the optimum (5m CL, GOLD and XYZ100; 1h XYZ100 on
2026-12-10 and GOLD on 2026-12-09).

**Where each fit stands against arch's likelihood** (design D2, as amended
with the owner's approval): every margin each horizon fits at the instant,
the walk's and the surprise's, refitted with arch and with galata-quant on
the same returns × 100.

- **galata-quant 0.8.0** fell short once where the check holds: ETH 4h,
  the surprise's walk on 2026-12-09, 0.18 below arch (−8.9e-5 a return).
  The likelihood has two optima on the persistence-one boundary; from its
  one start galata-quant reached α 0.16, β 0.84, and arch α 0.066,
  β 0.934. **galata-quant 0.8.1** searches from six of arch's grid points
  and reaches arch's (5e-7 higher).
- **Under 0.8.1**, 112 margins over the three instants: 72 held, none
  below arch by more than 1e-6 × n, the smallest +3.8e-13 a return. 40
  reported, because arch's own fit left its constraint, persistence above
  1. The largest shortfalls among them are GOLD at 1h: arch did not
  converge, at α + β = 1.00089 (galata-quant on the boundary, 1.17 lower),
  and 1.00002 (0.026 lower).

**What it took.** The fitted horizons add to a run what a GARCH fit per
instrument and horizon costs, twice (each walk and the surprise's), from
six starts: a 4h series of 2,000 returns fits in 66 ms, a 1h series of
5,600 in 141 ms. The monitor's critical value is simulated once a run
(about 1.2 s).

**What a run costs on Linux** (task 4.5): `galata-flows:84f0ce4` on the
development Mac, 4 CPUs and 20 GB as the lane, the 2026-12-10 copy,
`galata-quant-signals varcov --out`, VmHWM sampled every 20 ms, twice each:

```text
declared            VmHWM       time        what it computed
5m alone            174 MB      30-32 s     5m: 7 instruments, 4,112 joint returns
every horizon       177 MB      108-117 s   30m, 1d, 1w (EWMA); 5m, 1h, 4h (fitted)
```

Memory is not what binds; time is. A run holds `galata-record` while it
fits, and production's 5m sample is longer than this copy's (1m bars since
2026-09-20 there, since 2026-11-13 here): about three times, so 5m's share
of a run may be about a minute and a half. A fitted horizon is computed only
when its bar has closed since the stored one: 5m at every run, 1h at the
:15 run, 4h every fourth hour. Under the ten minutes design D9 stops at.

## The fitted horizons' first run on production — 2026-12-13

`port-fitted-covariance-to-rust` task 6.3. `galata-flows:3e1f0ec` went live
on the production Mac at 15:53 UTC. The 16:15 `derive-the-covariance` run
(`varcov-1797178500018600`) wrote, read back through galata-markets'
signals route:

```text
horizon   asof            what
1h        2026-12-13 15:00   present: garch-t/ccc, deseasonalised, n_eff 5,640
4h        2026-12-13 12:00   present: garch-t/ccc (GARCH since the verdict), n_eff 2,045
5m        2026-12-13 15:35   absent: "no joint return at 2026-12-13 15:35: CL has none"
                             (Sunday: CL does not trade; the rule the EWMA horizons share)
```

With them: `correlation_target`, beta, absorption, surprise, turbulence,
`constancy`, `monitor` and each instrument's `tail`. 1h's constancy test
rejects a constant correlation over the last 30 days strongly (Engle and
Sheppard p 2.3e-26, statistic 133.5); 4h's monitor raised no alarm in its
epoch from 2026-12-03 (k 63 against a baseline of 540, critical 2.88). BTC
1h: σ next bar 0.90%, VaR 99% 2.67%, ES 97.5% 2.73%.

**galata-watch does not read them on production.** Its three checks on
these rows (`max_correlation_target_gap`, `max_constancy_p`,
`monitor_alarms`) are switched off there: the `[watch]` block of
`config/datawatch.toml` is a commented example. The owner chose on
2026-12-13 to leave them off and close the slice; switching them on is a
decision of its own. On today's figures 1h constancy would raise a
correlation regime flag once two consecutive runs are below 0.001.

## What capture spends at Hyperliquid, on production — 2026-12-23

`resume-walk-and-report-capture-weight` (tasks 4.2 to 4.4), read on the
production host. The change reached production with the capture image of
2026-12-13 22:25 UTC; the development host no longer runs capture (it takes
production's market data), so these figures are production's, not a
development hour's. 30 instruments, read from `var/status/datawatch-hyperliquid.json`
at 2026-12-23 12:27 UTC, after 9 days 14 hours without a restart (about
13,800 minutes):

| Purpose | Weight since start | A minute, on average |
|---|---|---|
| `settle` | 1,902,851 | 138 |
| `reference` | 220,740 | 16 |
| `gap` | 7,399 | 0.5 |
| `history` | 1,890 | (boot) |
| `walk` | 1,226 | (boot) |
| all | 2,134,106 | 155 |

The allowance capture's share gives is 300 a minute; the last full minute
read 143. The venue refused 8 requests for pace in those nine days, the last
at 2026-12-22 21:06 UTC, inside a run of gaps filled one after another after
a reconnect. The settle is nine tenths of the spend and stays as it is: the
stream's last message is not the bar (*Whether the stream's last candle
message is the bar*, above). Derive spends weight on reference reads only
(69,271 since start) and was refused nothing.

The boot of 2026-12-13 22:28 UTC read the record for the newest held bar of
each walked width in 282 ms and found all 90 (30 instruments at 1h, 4h and
1d); every walked width resumed, none was asked whole. That boot's walk and
history together weighed 3,116. Before the change each walked width was asked
for its whole reach, 104 a width per instrument: 9,360 for the same 90 pairs
before the 1m and funding walks, computed from the declared cost rule, not
measured (no boot before the change was weighed, since capture stated no
spend then).

## What the account record holds for a booking — 2026-12-23

`add-normalized-trade-model` tasks 1.1 to 1.3, on production, by
`examples/measure-bookings.rs`: `history` over the ledger's projection and
paper's (read only, about four seconds), and `settlements` against mainnet REST,
400 ms apart, signed by the ledger's session key from the vault. The program was
built elsewhere and removed afterwards. No account, instrument, identifier or
amount is recorded.

**1.1: `private/get_option_settlement_history` answers the ledger's key**, whose
scopes were `trade:all` and `account_info`. Whether a key with no scope may call
it was not measured.

```text
asked with                {wallet}; it documents no window and no page
result                    settlements[], and nothing beside it
a settlement              subaccount_id, expiry: numbers
                          instrument_name, amount, settlement_price, settlement_value,
                          option_settlement_pnl, option_settlement_pnl_excl_fees: strings
null fields               none
two reads, 400 ms apart   the same
settlements held          4, expiries 2026-12-06 to 2026-12-18
```

- **Every field a settlement booking needs is stated**: the account
  (`subaccount_id`), the option (`instrument_name`), when (`expiry`, in
  seconds), the quantity (`amount`, signed as the position was held), the price
  and the cash (`settlement_value`).
- **`settlement_price` is the underlying's.** `settlement_value` was the
  intrinsic value at that price times `amount` on 4 of 4, within a cent.
- **Subaccount, instrument and expiry identify one**: 4 rows, 4 ids. No
  settlement id and no settlement time is stated.
- **Nothing was missing**: of the options traded in the last 365 days, 4 were
  held past expiry and all 4 are settled there. How long the venue keeps one is
  not known beyond the oldest, 17 days.
- **Trades**: 46 in 365 days. Two state an `rfq_id` and a `quote_id`, none a
  `block_trade_id`, and none is marked `is_transfer`, so the shape of a
  transferred position is still unmeasured.

**1.2: every row, by what it is.** Products are the reference data's (105
instruments; no option lacks its strike, right or expiry).

```text
rows   venue         kind               what                          fee
  24   derive-xyz    fills              option                        currency not stated
  22   derive-xyz    fills              perp                          currency not stated
  44   derive-xyz    funding_payments   perp
   2   derive-xyz    ledger_updates     deposit, in                   stated
   6   derive-xyz    ledger_updates     transfer, 3 in and 3 out      stated
   3   derive-xyz    liquidations       opened, solvent
  17   derive-xyz    liquidations       taken, 14 position and 3 collateral
5516   hyperliquid   fills              perp                          USDC
  50   hyperliquid   fills              NO REFERENCE, not a pair      USDC
  14   hyperliquid   fills              NO REFERENCE, a spot pair     HYPE 9, USDC 5
5047   hyperliquid   funding_payments   perp
  69   hyperliquid   funding_payments   NO REFERENCE, not a pair
  14   hyperliquid   ledger_updates     send, 8 in and 6 out          stated
   1   hyperliquid   ledger_updates     withdraw, out                 stated
   4   hyperliquid   liquidations       taken, market
 816   paper         fills              810 perp, 3 option touched,   USDC
                                        3 option settled
1575   paper         funding_payments   NO REFERENCE: names no venue
   7   paper         ledger_updates     paper_epoch
```

The counts sum to the rows read for every kind. No row lacks its venue time.

- **133 real rows have no reference**: 14 are Hyperliquid spot pairs, and 119
  are on Hyperliquid instruments the deployment does not capture. Reference
  data covers captured instruments alone.
- **A paper funding row names no venue**, unlike a paper fill, so its 1,575
  rows cannot be looked up by the row alone.

**What identifies a row.** `(trade_id, order_id)` for a fill, and the keys
proposed for ledger updates and liquidations, are unique on every account.
Funding by instrument and time is unique on Hyperliquid and paper and **not on
Derive**:

```text
Derive funding                              rows   ids
by subaccount, instrument and time            44    33
by subaccount, instrument and batch_uuid      44    25
rows sharing an instrument and time           11 pairs, their amounts different in all 11
```

So Derive pays one position twice at one moment, and only the amount tells the
two apart. All 44 events state `batch_status` `Settled`.

**1.3: the multiplier is one** wherever a recorded value could test it. Each
ratio is the venue's figure over the same at a multiplier of one, passing
within 1%:

```text
venue and product              tested by                                     rows
hyperliquid perp               value less unrealised P&L, over size × entry  2,969,468, all one
hyperliquid perp, no reference the same                                         18,018, all one
derive-xyz option              mark_value over amount × mark                     23,381, all one
derive-xyz option              unrealised_pnl over amount × (mark − average)     23,481, all one
derive-xyz perp                unrealised_pnl over amount × (mark − average)      7,215, all one
derive-xyz collateral          mark_value over amount × mark                     15,913, all one
hyperliquid spot               a sale's fee rate over a buy's                     1 ratio, one
paper                          not testable from its rows
```

- **A Derive perpetual's `mark_value` is not its notional**: none of 7,215 rows
  was within 1% of amount × mark. The venue settles perpetual P&L in cash, so it
  is what has not been settled yet. A reader must not take it as exposure.
- **Hyperliquid spot rests on little**: the one fee ratio, and 11 of 14 fills
  that end, in tokens, where another starts.
- **Paper's is one by construction**: the engine values a position as size ×
  price (`galata-paper/src/core/mod.rs`). Its three option settlements and its
  spot, which has no row yet, were not tested.

## The whole account record, converted — 2026-12-23

`add-normalized-trade-model` group 3, on production: `galata_book::bookings`
over both ledgers and paper's, by a throwaway program, read only, about three
seconds. Reference data was the tape's instruments and Hyperliquid's whole
public listing (11 dexes, 590 perpetuals, 362 spot pairs).

```text
venue         events   bookings                                             unconverted
derive-xyz       104   118: 60 fill, 44 funding, 8 transfer, 6 fee          0
hyperliquid   10,723   10,718: 5,585 fill, 5,119 funding, 13 transfer, 1 fee   2
paper          2,399   2,399: 813 fill, 1,576 funding, 3 settlement, 7 transfer   0
```

- Two builds of each were identical.
- **With the whole listing no instrument lacks its terms**: the 133 rows with
  no reference in the captured set all resolve.
- **The two are sends that state a fee.** The venue names its token and
  `LedgerUpdate` does not keep it.
- The 46 Derive fills do not say whether they were transfers: the projection on
  production predates that column.

**What a Derive liquidation takes.** The 17 rows are three takings: 14 positions
and 3 USDC slices. Every position had a mark on the tape under one second old.
Each figure is the taking's cost, as a share of the options' value taken plus
the cash:

```text
taking                       options valued at mark   and the perpetual's unsettled P&L
4 options                    1.7%                     the same, none held
4 options                    2.1%                     the same, none held
5 options, 1 perpetual       1.4%                     -2.0%, a gain
```

- **So a perpetual is given no value of its own.** Counting its unsettled P&L
  turns a cost into a gain, and it was settled to cash in the same interval
  (2026-12-05, above). This rests on one taking.

**What follows**: a taking is booked as a fill of each position at the venue's
mark, and a fee for what the cash fell short. With no fresh mark for one of
them, none of it is booked.

## The settlement capture on the real record — 2026-12-23

`add-normalized-trade-model` group 4, on production, read only, about six
seconds: Derive's and Hyperliquid's events normalised again from the raw
record, one read of Derive's settlement history, then the fold and the
bookings.

```text
venue         events   bookings                                                  unconverted
derive-xyz       108   122: 60 fill, 44 funding, 8 transfer, 6 fee, 4 settlement   0
hyperliquid   10,749   10,748: 5,606 fill, 5,124 funding, 15 transfer, 3 fee       0
paper          2,400   2,400: 813 fill, 1,577 funding, 3 settlement, 7 transfer    0
```

- **The two Hyperliquid sends name their fee's token**, and none states a
  second fee.
- **No fill was ever restated** with a figure a booking uses: 5,606 on
  Hyperliquid, 46 on Derive. No revision has been seen for real.
- **Derive lists only some of a wallet's subaccounts at a time.** The listing
  moved between two of them five times in 25 days, both listed for one read at
  each move. One of the 4 options settled in the one not listed now, so a
  settlement read naming only listed subaccounts lost it.
- **All 4 settled the amount the book held**, and all 4 were worthless. On 2,
  what the fold realises equals the venue's P&L before fees. On the other 2
  the venue's loss is larger by 1.15 times what the position had cost: both
  options had been cut by the liquidations, after which the venue keeps the
  whole original cost.
- The live fold agrees and differs with the snapshots as production's does
  (1,187 differences, all 2026-12-03 to 2026-12-09).

## Building bookings on read — 2026-12-23

`add-normalized-trade-model` task 5.2, each build made five times in release.
Memory is what the step added at its peak, the events themselves not counted.

**The real record**, on production, read only: each venue's largest account.

```text
venue         events   converted to bookings     positions at two moments
hyperliquid    7,241   9.5 to 11.3 ms, 13.4 MB   11.3 to 11.9 ms, 2.4 MB
paper          2,050   5.3 to 5.4 ms,   5.2 MB   3.0 to 3.2 ms,   0.7 MB
derive-xyz        91   0.1 ms,          0.2 MB   0.1 ms,          under 0.1 MB
```

**A synthetic record**, half fills and half funding on 40 perpetuals, on the
development Mac, to see how it grows. The first size is all of Hyperliquid's.

```text
events       converted to bookings            positions at two moments
10,749       15 to 24 ms,        22 MB        about 19 ms,        4 MB
107,490      180 to 205 ms,      209 MB       about 220 ms,       37 MB
1,074,900    2,063 to 3,398 ms,  2,701 MB     2,524 to 2,976 ms,  371 MB
```

- **No cache.** The largest account builds in about 23 ms and 13 MB. Time and
  memory grow about in step with the record: 107,490 events, fifteen times that
  account, take under half a second and about 210 MB.
- Neither times reading the Parquet files on its own.
