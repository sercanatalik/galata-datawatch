# galata-markets: market data over HTTP

`galata-markets` (`crates/galata-markets`, `add-galata-markets`) is the one
door for market data: history from the tape, candles at a period, what
exists, and the live window. A client needs its token and nothing else; it
never connects to the bus. The service reads the tape and the archive
read-only, reads the bus as `markets` and publishes nothing but the shared
watchlist's entries, and links no venue transport
(`scripts/check-markets-no-transport.sh`).

**Every request but `/health` and `/v1/health` carries a client's token**, as
`Authorization: Bearer <token>`. The clients are a table in the code
(`controlboard`, `watcher`, `operator`, `risk`, `mcp`, `telegram`), each token held in the
vault as `GALATA_MARKETS_TOKEN_<CLIENT>`. No token and a token not issued are
refused alike, and the refusal names no client. galata-markets refuses to
start without every client's token.

Every client reads market data, the watchlist and health. What else each is
granted (`crates/galata-markets/src/access.rs`):

| Client | Who | Account and risk data | Paper accounts | Watchlist and strategy writes | Algo writes | Real orders |
|---|---|---|---|---|---|---|
| `controlboard` | galata-desk | reads | reads, writes | both | switches | none |
| `watcher` | galata-watcher | reads | reads | none | none | none |
| `operator` | the owner's scripts | reads | reads, writes | both | records, switches | halts and resumes; reads client orders |
| `risk` | galata-risk | reads | reads | adds to the watchlist | none | none |
| `mcp` | galata-mcp (`add-exec-shared-accounts`) | reads | reads, writes | a strategy's PnL start only | none | places on the shared accounts named for it, and reads its own ([below](#real-orders-by-hand-a-client-on-a-shared-account)) |
| `desk` | the desk app, by tailnet login and no token ([below](#the-listener-admitted-by-tailnet-login)) | reads | reads, writes | both | switches | places on the shared accounts named for it, and reads its own; halts, and does not resume |
| `telegram` | the Telegram app's backend (`add-telegram-app`), acting for an admitted login ([below](#the-telegram-app-acts-for-a-login)) | reads | reads | watchlist only | stops: disables and pauses any algo, resumes a paper one | places on the shared accounts named for it, and reads its own; halts, and does not resume |

### The Telegram app acts for a login

`telegram` is a token client, and each of its writes names the person it is
for, in the header `Galata-Acting-For: <login>`:

- **Which logins:** the login must be on `[markets.admitted] logins`, the list
  the desk's listener admits. It is compared lower-cased.
- **Refusals:** a `telegram` write naming none, or one not on the list, is
  `403`, and nothing changes. A deployment with no such list takes no
  `telegram` write at all. A read needs no login.
- **Only `telegram`'s header is read.** The header is ignored from every other
  client. galata-markets takes `telegram`'s word for the login, as it takes its
  token: the app's backend admits the owner itself, by Telegram's signature
  and the login Tailscale states to it.
- **What records the login:**
  - an algo's change history and a halt keep it beside `telegram`, as they
    keep a desk login beside `desk`;
  - an order and a watchlist entry name `telegram` as their client;
  - every `telegram` write is logged with its login, method and route, and
    never its body.

| Route | Answers | As |
|---|---|---|
| `/v1/tape/{kind}?venue&ticker&from&to[&format=json][&every]` | one dataset's rows over a venue-time window | Arrow IPC, or JSON with `format=json` |
| `/v1/candles?venue&ticker&period&from&to[&series][&format=json]` | candles at a period (`tape::bars`); with `series=mark` or `series=iv`, bars of the instrument's sampled mark or implied volatility, for instruments the venue gives no candles for | Arrow IPC, or JSON with `format=json` |
| `/v1/prices?venue&tickers[&since]` | each ticker's newest mid and mark from the market window, and its range since a moment | JSON |
| `/v1/venues` | each venue, its dexes, and its capture's latest health | JSON |
| `/v1/instruments?venue&base&contract_type&active&asset_class&at` | each instrument's reference data, in the one format, with its `asset_class` (`crypto`, `equity`, `commodity`, `index`, `fx`, `other`) and `asset_class_source`: `venue` where the venue states a category (Hyperliquid's builder-dex markets), `declared` where `[markets.asset_classes]` names it, an option taking its underlying's; absent, never guessed, with neither. `asset_class` filters by it | JSON |
| `/v1/instruments/{venue}/{ticker}` | the same, and what the tape holds for it | JSON |
| `/v1/risk` | the book's newest risk measurement across every venue, from galata-risk (`add-risk-controls`): VaR, gross, factors, the basis breakdown, the options' gamma and vega losses and the stablecoins held (schema 2, `extend-book-risk`), and each strategy's risk (below); to the clients granted risk data | JSON |
| `/v1/risk/paper/{alias}` | a paper account's newest measurement, as `/v1/risk`'s, with its own strategies and no limits (`add-strategy-risk`); to the clients granted risk data and paper reads, and to any other the account does not exist | JSON |
| `/v1/risk/live` | the book's every measurement and limit change, resumable by `Last-Event-ID`; never a paper account's | server-sent events |
| `/v1/watchlist` | the shared watchlist: the pinned set, then every entry by when it was added (`watchlist-api`) | JSON |
| `/v1/watchlist/live` | the same as `event: snapshot`, then each `add` and `remove` | server-sent events |
| `POST /v1/watchlist` | add a perpetual (`venue`, `dex`, `ticker`) or an option (`venue`, `underlying`, `expiry`, `strike` as a string, `right`); to the clients granted watchlist writes | JSON |
| `DELETE /v1/watchlist/{venue}/{dex}/{name}` | remove an added entry; `main` is the main dex; to the clients granted watchlist writes | JSON |
| `/v1/watchlist/candidates/{venue}[?q]` | what can be added: a perpetual venue's perpetuals by dex, an options venue's underlyings and its perpetuals | JSON |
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

**The book's net exposure and its sub-books** (`risk-by-book`) ride in the
same measurement too, optional. `net_usd` is every factor's netted exposure
summed, signed, positive when the book is long; it is stated whether or not
the VaR is, and withheld, as the gross is, while a holding cannot be valued.
Where the overlay names sub-books (`[[risk.books]]`, each a `name` and its
`accounts` as `venue/alias` or `venue/*`), `books` lists each, in that order
and then `other` for any account none names: its configured and holding
accounts, `gross_usd`, `net_usd`, `exposure_usd` by factor, `var_alone_usd`,
`var_share_usd` and `share_pct` under the book's Σ, its strategies as
`parts`, and `vega_usd`, its options' venue-stated vegas summed, signed, USD
per volatility point: zero with no option, `null` where an option's vega is
not stated, which `vega_unmeasured` names. A sub-book named twice, named
`other`, naming no account or an account not written so keeps galata-risk
from starting. Accounts in examples: `example_s1`, never a deployment's.

```sh
T="Authorization: Bearer $GALATA_MARKETS_TOKEN_OPERATOR"
M=http://<the Mac's tailnet name>:<port>

# A day of BTC's funding, as Arrow IPC.
curl -sH "$T" "$M/v1/tape/funding?venue=hyperliquid&ticker=BTC&from=1795564800000000&to=1795651200000000" -o btc-funding.arrows

# The same day's funding as JSON.
curl -sH "$T" "$M/v1/tape/funding?venue=hyperliquid&ticker=BTC&from=1795564800000000&to=1795651200000000&format=json"

# 30 days of BTC's funding, one row an hour.
curl -sH "$T" "$M/v1/tape/funding?venue=hyperliquid&ticker=BTC&from=1795564800000000&to=1798156800000000&format=json&every=3600000000"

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
# A Derive perpetual is added as any perpetual is, from Derive's `main` listing.
curl -sH "$T" -H 'content-type: application/json' -X POST "$M/v1/watchlist" \
  -d '{"venue":"derive-xyz","ticker":"BTC-PERP"}'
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
  - **Writing needs the grant**: `controlboard` (galata-desk), `operator`,
    `desk`, `telegram` (the Telegram app), and `risk` (galata-risk, which
    adds each option the book holds). The watcher and `mcp` read it; their
    writes are `403`.
  - Adding an entry already watched, pinned or not, changes nothing and says
    `already_watched`; removing one that is absent changes nothing.
  - **The book keeps a market on the list** (`add-telegram-app`). Removing
    an entry is refused (`409`) in two cases, with the reason in the
    answer:
    - **a live position:** a real account holds a position in it, by the
      newest book-risk measurement's perpetual and option legs. A spot
      balance is no position in a perpetual of its name.
    - **resting orders:** an order rests in it, by any real account's newest
      open orders.

    Once the position is closed and measured again, or the last order is
    gone, the entry is removed. Whether either holds is never guessed: a
    measurement that cannot be read or is older than 15 minutes, or an
    account's orders that cannot be read, refuse the remove as `503`. Where
    galata-risk has never published a measurement, only the orders are
    read. Paper accounts are not read.
  - An option's row carries its underlying, strike, the venue's expiry and its
    right, and `expired` once that has passed: it stays until removed.

- **History is the tape's own columns**, prices `Decimal128(38, 18)`, oldest
  first. Each answer's Arrow schema metadata says where the tape ends,
  `galata.bound.<venue>`: the live stream continues after that position with
  nothing missing and nothing repeated.
- **History as JSON** (`format=json`) is the same rows in the same order and
  columns, decimals as exact strings and a null as `null`, under `rows`, with
  `kind`, `venue`, `ticker`, `from` and `to` as asked and `bound` (where the
  tape ends, `null` where it holds none of the venue). The same limits apply.
  A format that is not offered is refused. Arrow stays the default.
- **History reduced** (`every=<microseconds>`, `serve-tape-newest-each`): for
  each ticker and each span of that length, the newest row in it, the tape's
  own and unchanged. A row is placed by `at_micros`, or by `recv_micros`
  where the venue stated no time, and one placed outside the window is left
  out. Funding is every update the venue sends, about 160,000 rows a market a
  day, most with no venue time: `every=3600000000` answers one an hour. The
  row limit counts what is answered; the window is still read whole. Spans
  are counted from the epoch, so an hour is a clock hour.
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

  **A report that cannot be read for a moment is judged as it last read**
  (`keep-last-status-read`). A service replaces its report by renaming a new
  file over it, and to another container the name is missing for about
  200 ms each time. So galata-markets keeps the last copy of each status
  document it read, and uses it for 10 seconds where the file is missing or
  is not valid JSON:
  - the file is read every time, and a good read replaces the copy;
  - the copy is judged as any report is, by the heartbeat inside it, so a
    service that stopped is seen no later;
  - a report not read for 10 seconds is absent, as before.

  The checks on a real order read galata-exec's report and the ledger's the
  same way ([real orders by hand](#real-orders-by-hand-a-client-on-a-shared-account),
  [algos](#algos)).

  Each service is `well`, `warning` or `down`. A finding has an identity,
  `<service>/<kind>[/<subject>]`, that stays the same while the fact holds,
  for instance:
  - `ledger:derive-xyz/held`;
  - `capture:hyperliquid/not-reporting`;
  - `flows/refused`.

  **A finding of kind `adopted` is a statement and lowers no state**: a
  service whose only findings are `exec:<venue>/adopted/<alias>/<coin>`, a
  position on an algo account adopted as the hand's
  ([execution](execution.md#a-position-held-by-hand-on-an-algo-account)),
  is `well`. galata-watcher says it once and sends no recovery.

  **A finding of kind `resynced` is a statement too**
  (`alert-on-algo-resync`): `exec:<venue>/resynced/<alias>/<coin>/<time in ms>`
  says an algo's position in a coin only it trades was set to the venue's
  after a hand trade
  ([execution](execution.md)). It names the account, the algo, the coin, the
  time and whether a hand fill or an adoption made it, never a size or a
  price. It stands while galata-exec's report lists that resync and for 24
  hours at most. A reader built before the kind takes it for a fault, so
  galata-watcher is updated first.

  `exec:<venue>/undetermined-fill/<alias>/<coin>` is a warning: a fill whose
  owner the venue has not stated for a minute, held with the hand's while
  galata-exec asks again
  ([execution](execution.md#whose-a-fill-is-and-a-fill-not-yet-known)).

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

## The live stream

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

## Account data

galata-markets serves the owner's accounts as it serves market data
(`add-markets-accounts`): what each account holds now, its history and its
live stream. They come from the ledger's projection (`[ledger] tape`,
mounted read-only) and the bus's account stream, and galata-markets changes
neither. An account is named by its venue and alias, never an address: the
projection is written by alias, and the account stream's subjects and rows
are too. The ledger's record, which holds the venues' answers with
addresses in them, is not mounted.

**Only clients granted account data are answered**: `watcher`,
`controlboard`, `operator`, `risk`, `mcp`, `desk` and `telegram` (`ACCOUNT_CLIENTS`, beside the
clients). Any other client's valid token, an algo's among them, is refused
with `403`, which names no account.

| Route | Answers |
|---|---|
| `/v1/accounts` | each account held, by venue and alias, with its `name` (the venue's own name for it, such as a Derive subaccount's label, or `null`), its `role` (`master`, `sub_account`, or `null` where the ledger has recorded none; never an address), `events_read_micros` (when the ledger last finished reading the account's events from the venue, whether or not that read found rows: the oldest of its event channels' newest reads; `null` for a paper account and where none is recorded) and each kind's newest time (the newest row's, which stands still on a quiet account) |
| `/v1/accounts/{venue}/{alias}/now` | each state kind's newest set, with the time it was read |
| `/v1/accounts/{venue}/{alias}/{kind}?from&to` | one kind's rows over a venue-time window |
| `/v1/accounts/live?accounts&kinds[&after\|&from]` | server-sent events from the account stream |

**Who placed a fill or an order.** Every row of `fills`, `orders` and
`order_updates` (in history, in `now` and on the live stream) carries
`placed_by` and `protective`:

| `placed_by.by` | When | `name` |
|---|---|---|
| `client` | the order's client id bears a granted client's mark | the client: `desk`, `mcp` |
| `algo` | it bears an algo's mark | the algo, as the registry named it; `null` where it names none (the `number` is always given) |
| `outside` | the order has no client id, or one with neither mark: placed at the venue by hand | `null` |
| `unknown` | a fill whose order galata-markets does not hold: no client id was stamped on it, and none of the window's order updates is its order | `null` |

A fill takes its order's client id, which the ledger stamps on `fills` as
`client_id`; a fill projected before the stamp takes it from the order
updates of the same window. On the live stream a fill's order is not held,
so a streamed fill is `unknown`; read it again from history for its maker.
`protective` is `true` for a client's take-profit or stop-loss (a trigger,
reduce-only, by the venue's own flags) and each of its fills, `false`
otherwise.

```sh
T="Authorization: Bearer $GALATA_MARKETS_TOKEN_WATCHER"

# The accounts held: hyperliquid acct, and each Derive subaccount by alias.
curl -sH "$T" "$M/v1/accounts"

# example's state now: positions, margin, balances, open orders, …
curl -sH "$T" "$M/v1/accounts/hyperliquid/example/now"

# example_derive_s3's fills over a day.
curl -sH "$T" "$M/v1/accounts/derive-xyz/example_derive_s3/fills?from=1795564800000000&to=1795651200000000"

# Continue that answer live, after its position.
curl -NsH "$T" "$M/v1/accounts/live?accounts=derive-xyz/example_derive_s3&kinds=fills&after=4211"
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
    the stream (seven days, within its byte cap) holds none, from the
    projection.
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
- **An account's liquidations** are the kind `liquidations`
  (`capture-liquidations-and-transfers`), on both venues.
  - Its history is one row per balance a liquidation changed: `phase`
    (`opened` or `taken`), `id`, `auction`, `method`, `share`, `cash`, `fee`,
    then `entry` (`position` or `collateral`), `ticker`, `amount` (the signed
    change) and `price`, and `trade_ids` where fills carried it out. The rows
    of one liquidation share its `id`; an opening is one row with no balance.
    Every figure is the venue's own, absent where it states none.
  - On the live stream it is one event, `Liquidation`, published once when
    the ledger records it, with its balances as two lists.
  - A Hyperliquid liquidation is made from the fills that carried it out and
    arrives with them. A Derive one is read from the venue's history, so it
    arrives up to an events pass (five minutes) after the venue's time for
    it: its `at_micros` is the venue's.
- **A ledger update says `direction`**: `in` or `out` of the account, null
  where the venue's answer does not say. Derive's deposits, withdrawals and
  transfers are ledger updates too, under each subaccount.
- **The live stream** follows up to 256 account and kind subjects (an
  account with no `kinds` is one). Each event is the bus's envelope, and
  its id is its position in the account stream.
  - It resumes with `Last-Event-ID` or `after`, and starts at a moment with
    `from`.
  - A position the stream no longer holds is refused (`410`), naming the
    oldest it does. So is a `from` before the oldest message it holds
    (`cap-bus-streams`): the stream keeps seven days or its 1.5 GiB cap,
    whichever is less, and what it removed is read from history.
  - A client that falls behind is disconnected, as on the market stream.
- **Every account route is a read.** galata-markets holds no venue
  credential, and its bus identity may read the account stream and the
  stream's last message per subject, and publish nothing.


## Paper orders

The one write galata-markets makes to account data, and it reaches no venue
(`add-paper-trading`): an accepted command is published to
`paper.orders.<alias>` and answered once the broker has stored it; galata-paper
executes it ([Paper trading](paper-trading.md#paper-trading)), and its outcome is read on the
account routes as `paper/<alias>`. **Paper reads and writes are granted
apart** (`add-strategy-risk`): `controlboard`, `operator`, `risk`, `watcher`,
`mcp`, `desk` and `telegram` read paper accounts, and only `controlboard`, `operator`, `mcp` and `desk`
write (create, reset, place, cancel), so galata-risk meets 403 on every
write. To every other client a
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

## Strategies

Every order belongs to a strategy, and galata-markets folds an account's
executions by it (`add-strategy-attribution`, `attribute-real-accounts`):
positions, PnL and exposure per strategy, down to each fill, for real and
paper accounts alike. **A strategy is a label, never part of execution**:
moving an order changes no fill, position or cash, only how the account's
executions are grouped here.

```text
GET    /v1/strategies/{venue}/{alias}[?epoch=n&period=p&lifetime=true]   every strategy, totals
GET    /v1/strategies/{venue}/{alias}/{strategy}[?epoch=n&period=p&lifetime=true]  its instruments
GET    /v1/strategies/{venue}/{alias}/{strategy}/fills[?ticker&from&to&epoch]   newest first
GET    /v1/strategies/{venue}/{alias}/bookings[?epoch=n]                 by its bookings, beside today's fold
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
PUT    /v1/strategies/{venue}/{alias}/{strategy}/pnl-from {at?, marks?}  its PnL from then on
DELETE /v1/strategies/{venue}/{alias}/{strategy}/pnl-from                its whole history again
GET    /v1/strategies/{venue}/{alias}/{strategy}/pnl-from/history        each start set or cleared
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
  `rename`, `openings`, `client-ids`, `bookings`, `opening` or `unattributed`
  (422).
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
- **Periods**: `?period=3h|6h|24h|7d|30d|all`, `all` by default. Realised PnL, fees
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
- **A strategy's PnL start** (`strategy-pnl-start`): from it on, the
  strategy's PnL is what it made after it. What it realised, paid in fees and
  received in funding before is dropped, and each position it held then is
  entered at its price then, so its PnL is zero at the start: a position held
  through it realises only the move since. A period that began before the
  start begins at it. Positions, fills and execution are untouched: it changes
  only how PnL is stated here, and only for that strategy. `?lifetime=true`
  reads the whole history as before. Each strategy states its `pnl_from`
  (micros, `null` with none), and every answer whether it is the `lifetime`.
  - `PUT … /{strategy}/pnl-from {"at": micros, "marks": {"BTC": "100000"}}`
    sets it; `at` is now where not given, never in the future (422). Each
    instrument held at `at` is priced from `marks` where given, else the live
    mark where `at` is within two minutes of now, else the tape: the close of
    the minute that ended by `at`, else the open of the one holding it. Where
    any has no price it is refused (422), naming them, and nothing is
    stored. A strategy the account has never held is 404. The answer states
    each price and where it came from (`given`, `live`, `tape`).
  - It is kept in the `STRATEGIES` bucket under
    `<venue>.<alias>.pnl-from.<strategy>`: `at`, `marks`, `sources`, the
    `before` it replaced, `by` and `set_at`. `DELETE` leaves a marker with no
    `at`; `/history` lists each, oldest first. It needs the PnL start
    grant (`PNL_START_CLIENTS`): every client granted strategy writes, and
    `mcp`, since a start changes what is reported and nothing that trades.
- **Every answer** states `computed_at` and the account stream `position` it
  reflects. It is cached per account until that account's own fills, funding,
  orders or holdings, or the overrides, change.

```json
{"venue": "paper", "alias": "alpha", "epoch": 1, "history_from": null, "lifetime": false,
 "period": "all", "total_includes_unrealised": true, "computed_at": 1795981706120555,
 "position": 9, "openings_unknown": [], "unresolved_pairs": [], "strategies": [
  {"strategy": "trend", "realised": "0", "unrealised": "-0.025", "fees": "0",
   "funding": "0", "total": "-0.025", "stale": false, "unvalued": [], "pnl_from": null,
   "exposure": {"BTC": {"spot": "0", "perp": "50.03", "options": "0", "net": "50.03", "units": 0.05}}}]}
```

That is 0.05 BTC bought at 1,001 under `trend`, marked at the 1,000/1,001
mid, from galata-markets' own test (`tests/strategies_live.rs`); the figures
are synthetic.

### From bookings

An account's strategies can be computed two ways: by today's fold of its fills
and funding, or from its [bookings](../crates/galata-wire/README.md), which
also hold settlements, liquidations, transfers and restated fills, under one
rule for every venue (`add-normalized-trade-model`).

`GET /v1/strategies/{venue}/{alias}/bookings` computes both over the whole
history, with no PnL start, and changes nothing. It answers:

- `differences`: each strategy, instrument and part (`size`, `entry`,
  `realised`, `fees`, `funding`) that differs by more than 0.000001, with both
  figures, `null` where unknown. `causes` names what the record holds that the
  two read apart: `settlement`, `fee_not_stated`, `transfer`, `liquidation`,
  `token_moved`, `account_fee`, `restated`. A cause is that instrument's, not
  proof of the whole difference. It is `accepted` where every cause is one of
  the first three.
- `unexplained`: how many are not accepted. It must be zero before a switch.
- `unconverted` and `openings_unknown`: events that made no booking, counted by
  reason, and holdings with no known opening.
- `serving`: `today` or `bookings`, what every other strategy route and rolling
  PnL answer this account from; `switched`, whether the setting names it.

`[markets] bookings = ["paper/*", "hyperliquid/acct"]` switches accounts, by
name or by venue; none is switched by default. Taking a name out switches it
back, and nothing is stored either way. **An account with anything under
`unconverted` or `openings_unknown` keeps today's fold**, whatever the setting
says, with a warning in the log, and is tried again after 30 seconds. A
restated fill is read within ten minutes. On bookings, a fee the venue did not state
makes `fees`, `funding` and the total `null`, where today it counts as zero,
and a cost on no instrument is listed under `account`. Fills are listed as
before either way.

## Rolling PnL

`GET /v1/pnl/rolling` answers PnL over the last 3 hours, 6 hours and day
(`3h`, `6h`, `1d`), each ending at the request (`add-telegram-app`,
`rolling-pnl`). It goes to the clients granted account data, for the book,
each real account, each algo and each position. It is galata's
mark-to-market figure, not the venue's own PnL.

- **A position**, one strategy's holding of one instrument on one account, as
  the [drill-down](#strategies) folds it with its whole history. Its PnL in a
  window is:
  - the PnL it realised in the window, less fees, plus funding;
  - plus its unrealised PnL now, less its unrealised PnL at the window's
    start.

  The start is marked at the close of the newest one-minute candle at or
  before it, or of the sampled marks where the instrument has no candles.
- **Sums:** an account is the sum of its positions, the book is the sum of
  the real accounts, and an algo is the sum of its strategy's positions.
  Paper accounts are not in it.
- **A position with no mark**, at the start or now, is `null` in that window,
  with `missing` saying which. Every total that would hold it is stated
  without it, and names it under `left_out`.
- **Computed when asked** from what galata-markets holds, and kept nowhere.

```json
{ "as_of_micros": 1797560000000000,
  "book":  { "3h": { "from_micros": …, "to_micros": …, "pnl": "1500", "left_out": [] }, "6h": …, "1d": … },
  "algos": { "<algo>": { "3h": …, "6h": …, "1d": … } },
  "accounts": [ { "venue": "hyperliquid", "alias": "<alias>", "windows": { "3h": … },
                  "positions": [ { "strategy": "…", "ticker": "BTC", "size": "0.5",
                                   "pnl": { "3h": "1500", "6h": "1500", "1d": "1500" }, "missing": {} } ] } ] }
```

## Real orders by hand: a client on a shared account

A **shared account** is one the owner also trades by hand: the master, or one
of its sub-accounts, declared under `[exec.<venue>] shared`
([Shared accounts](execution.md#shared-accounts-an-account-the-owner-also-trades-by-hand)).
No algo places there. A client granted real orders (`mcp`, `desk`, `telegram`; `ORDER_CLIENTS`)
places on the shared accounts `[exec.<venue>.clients.<name>]` names for it,
through the routes an algo uses on its own account
(`add-exec-shared-accounts`). galata-markets checks the order and publishes
it; galata-exec checks it again, signs it, and reports what became of it.

```text
GET    /v1/exec/accounts                                    where and within what it may trade
POST   /v1/exec/{venue}/{alias}/orders                      place    {client_order_id, ticker, dex?, side,
                                                                      size, price, time_in_force?,
                                                                      reduce_only?, strategy?, type?}
PATCH  /v1/exec/{venue}/{alias}/orders/{client_order_id}    amend    {price?, size?}
DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}    cancel one of its own
DELETE /v1/exec/{venue}/{alias}/orders                      cancel every one of its own
GET    /v1/exec/{venue}/{alias}/orders                      its open orders
GET    /v1/exec/{venue}/{alias}/orders/{client_order_id}    what became of one
```

```sh
T="Authorization: Bearer $GALATA_MARKETS_TOKEN_MCP"
J='Content-Type: application/json'
E="$M/v1/exec/hyperliquid/example"

# A limit buy that rests until cancelled, under the venue's name as its strategy.
curl -X POST -H "$T" -H "$J" "$E/orders" \
  -d '{"client_order_id": "o-1", "ticker": "BTC", "side": "buy", "size": "1", "price": "100"}'

# A market sell: fill at once or not at all, at no worse than 99, only reducing the position.
curl -X POST -H "$T" -H "$J" "$E/orders" \
  -d '{"client_order_id": "o-2", "ticker": "BTC", "side": "sell", "size": "2", "price": "99",
       "time_in_force": "ioc", "reduce_only": true, "strategy": "basis-carry"}'

# Move the first order's price; cancel it; cancel every order of the client's own.
curl -X PATCH -H "$T" -H "$J" "$E/orders/o-1" -d '{"price": "99"}'
curl -X DELETE -H "$T" "$E/orders/o-1"
curl -X DELETE -H "$T" "$E/orders"

# What became of an order, and what rests.
curl -sH "$T" "$E/orders/o-2"
curl -sH "$T" "$E/orders"
```

A command that passes is answered `202` with `{"cloid", "stored": true,
"repeat": false}` once the broker stored it: **stored, not placed**. What the
venue made of it is read back by its id.

- **Who is admitted.** A client without the grant is `403`. The granted
  client on an algo account is `403`, on a shared account the configuration
  does not name it for `403`, and on an account galata-exec does not trade
  `404`. An algo asking for a shared account is `403`, and an algo's record
  naming one is refused (`422`).
- **A limit order, and no other.** `size` and `price` are decimal text; a
  JSON number is refused, naming the field. `side` is `buy` or `sell`.
  `time_in_force` is `gtc` (rest until cancelled, the default), `ioc` (fill
  at once or not at all) or `alo` (post-only). **A market order is an `ioc`
  order at the worst price the client accepts.** `type` may be left out or
  `limit`; any other, a stop or a take-profit among them, is refused as
  unsupported (`422`), and a trigger price is no field of an order here.
- **`client_order_id` is the client's own id**, letters, digits, `-` and `_`,
  at most 64. With the client's number it gives the venue's client id
  (`galata_wire::client_id`), which marks the order as galata's and names the
  client for good. **An id places once**: a placement repeated under an id
  already used is answered `202` with `"repeat": true` and the first order's
  `status`, and nothing is published again, so a retry after a lost answer is
  safe. An order refused here left no trace, and its id may be used again.
- **Each order names a strategy**, the venue's name where it names none. The
  strategy is stored by the order's venue client id before the command is
  published, so its fills are attributed in the
  [drill-down](#strategies) as a desk order's are. A strategy an algo holds
  is refused (`409`, naming the algo), and `client-<name>` is no strategy's
  name anywhere: not an order's, an algo's, a move's or a rename's (`422`).
- **The limits are the configuration's** (`order_usd`, `instrument_usd`),
  read at start and checked here and again by galata-exec
  (`galata_wire::exec::checks`):
  - an order worth more than `order_usd` is refused;
  - an order that would leave the **account's** position in the instrument
    worth more than `instrument_usd`, what was opened by hand and the
    client's own resting orders on that side counted, is refused; one that
    leaves the position smaller always passes;
  - a reduce-only order is taken only opposite the account's position and
    for no more than it, is sent with the venue's own reduce-only flag, and
    is held to neither limit;
  - a limit the configuration leaves out refuses every order, naming it.
- **Nothing new on an untrusted view**: while the account is halted,
  galata-exec's heartbeat is older than a minute, the ledger's stream of the
  account is down, galata-exec has not recorded the account's positions
  since it started, or the instrument is mismatched. The refusal (`409`)
  names the case. **A cancel passes every one of these.** The ledger's
  verdict on how far back the account's fills reach (`lost`, for a master
  with years of history) is not a ground here, as it is on an algo account.
- **A report missing for a moment refuses no order**
  (`keep-last-status-read`). Each order, a client's or an algo's, is checked
  against galata-exec's report and the ledger's. Where one cannot be read at
  that instant, the order is checked against the copy read last, if that was
  within 10 seconds, by what the copy states: a mismatch it names still
  refuses, and so does a heartbeat older than a minute. Before 2026-12-10 a
  single missed read refused an algo's order as "the strategy window is not
  rebuilt since galata-exec started".
- **The price band** is galata-markets' alone, since galata-exec holds no
  market data. A buy priced above the instrument's newest mid by more than
  `price_band_pct` percent, or a sell below it by more, is refused (`409`,
  `price_band`), naming the band and the mid. With no quote of the instrument
  in the market window younger than a minute, every order on it is refused
  (`no_mid`). A price behind the mid is never refused on this ground.
- **The rate** is `orders_per_minute` placements and amendments in a rolling
  minute; one more is refused as `rate_limited` (`429`). A refused order is
  not counted. A cancel is never counted and never refused for the rate.
- **A client amends and cancels its own orders alone.** An id names only what
  the client itself placed under it, so no route reaches an order placed by
  hand or by another client. An amendment states the new `price`, `size` or
  both, keeps the rest, and is held to the limits, the band and the rate as
  an order is. An order no longer open is refused naming its status (`409`),
  one never seen is `404`. Cancelling every order is one command naming the
  client: galata-exec cancels the orders carrying the client's number and
  leaves every other resting.
- **Halting is the operator's**: `POST /v1/exec/{venue}/{alias}/halt` and
  `/resume` take a shared account as they take an algo account.

**A take-profit or a stop-loss** is the one other order a granted client
places (`protective-orders`). Each closes at market when the venue's mark
reaches its trigger price, and is sent reduce-only. There are two shapes, and
an algo is refused both as unsupported:

| Shape | The request states | What reaches the venue |
|---|---|---|
| On a position the account holds | `type`: `take_profit` or `stop_loss`, `ticker`, `trigger_price`. No `size`, `price` or `time_in_force`; `side` may be left out. | One trigger covering the whole position, whatever its size when it triggers, on the side that closes it. |
| Carried by a limit order | The limit order, with `take_profit`, `stop_loss` or both as trigger prices. | The entry and what it carries, in one request. They take effect once the entry fills, for the entry's size. |

- **A trigger price is checked on its own terms.** A take-profit is on the
  profitable side of its reference and a stop-loss on the losing side
  (`409`, saying which side it must be on and of what). The reference is the
  instrument's newest mid for a trigger on a held position, and the entry's
  own limit price for one an entry carries. It is on the instrument's price
  grid where the window holds the instrument's terms (`price_rules`). **The
  price band is not applied to it**: a stop far from the mid is the point of
  a stop. The entry's own price is still held to the band.
- **Neither limit holds it**, since it can only make the position smaller:
  a position larger than `order_usd` can still be protected, and a client
  with a limit left out can still place one. It counts against the rate as a
  placement, and its amendment as an amendment.
- **On a held position it needs one**: with none in the instrument it is
  refused as `no position to protect`, and with no mid younger than a minute
  as `no_mid`.
- **Its price is changed in place.** `PATCH` with the new trigger price as
  `price` amends the venue's order, so the position is never without it. It
  has no `size` to change. The new price is checked as a new one is.
- **A halt refuses a new one and a moved one**, as it refuses every order and
  amendment; a cancel is taken.
- **Cancelling every order leaves them resting.** `DELETE .../orders` cancels
  the client's limit orders and answers `protective_left`, how many
  take-profits and stop-losses of its own still rest, as its window lists
  them. `DELETE .../orders?protective=true` cancels those too.
- **On the order stream a command bearing a trigger is written under schema
  2**, which a galata-exec from before triggers refuses. It would otherwise
  ignore the field and sign a plain limit order. Every other command is
  written as it always was.

**A TWAP order** is the venue's own time-weighted order, on Hyperliquid alone
(`twap-orders`). One request starts it; the venue then slices it over the
stated minutes, and galata sends no slice. An algo is refused it as
unsupported, and so is any other venue.

```text
POST /v1/exec/hyperliquid/{alias}/orders   {client_order_id, ticker, dex?, side, size,
                                            type: "twap", minutes, reduce_only?, strategy?}
```

- **It states no price.** `price`, `time_in_force`, `trigger_price`,
  `take_profit` and `stop_loss` are refused on it (`422`), and `minutes` on
  any other order. The price band does not apply: **each slice is bounded
  only by the venue's own slippage cap**, which is wider than a client's band
  can be.
- **`minutes` is within the venue's bounds**, 5 to 1,440, and `size` on the
  instrument's size step where the window holds its terms (`409`, naming
  them).
- **`twap_usd` holds it**, in place of `order_usd`: its whole size at the
  instrument's newest mid. A client with no `twap_usd` places no TWAP, and
  its other orders are taken as before. **`instrument_usd` holds it whole**,
  and counts what the client's running TWAPs on that side have yet to fill,
  for every later order and TWAP. A reduce-only TWAP is held to the position
  alone, as a reduce-only order is. With no mid younger than a minute it is
  refused as `no_mid`. galata-markets writes the mid it used into the command,
  and galata-exec checks the limits again at that figure.
- **It counts once against the rate**; its slices are not counted.
- **It is not amended**: the venue offers no amendment (`422`). `DELETE
  .../orders/{client_order_id}` stops it, and is taken while the account is
  halted. A TWAP started on the venue's own site is no client's, and is `404`.
  `DELETE .../orders` stops the client's running TWAPs with its orders, and
  answers `twaps_cancelled`, how many.
- **On the order stream its placement and its cancel are written under
  schema 3**, as commands of their own (`place_twap`, `cancel_twap`).

**What became of an order** is read from the strategy window, where
galata-exec publishes it under the client's reserved name
(`strategies.<venue>.<alias>.client-<name>.*`, kept seven days), never from
the venue. Only the client that placed an order and `operator` read it; any
other client is `403`.

```json
{ "client": "mcp", "client_order_id": "o-2", "cloid": "0x6763…",
  "status": "filled", "order_id": "502", "coin": "BTC", "side": "ask",
  "execution": { "version": 1, "mode": "native", "owner": "mcp",
                 "lifecycle": "filled", "outage": "reconcile_before_retry" },
  "size": "2", "price": "101", "remaining": null, "reduce_only": false,
  "type": "limit", "trigger_price": null, "minutes": null,
  "filled": "2", "average_price": "102",
  "cancelled_by": null, "cancel_reason": null,
  "refused_by": null, "reason": null, "last_refusal": null, "updated_ms": 14 }
```

- `execution` identifies the owning client and enforcement mode. Version 1
  mirrors the status in `lifecycle` and uses `partial` for a working order
  with fills. A native order may survive a lost connection. Read its status
  and reconcile the order and fills before retrying. Older servers omit
  this object.
- `status` is `submitted` (stored, and galata-exec has not said yet), `open`,
  `unknown` (the outcome is uncertain),
  `filled`, `cancelled`, `rejected`, or `refused`; a word of the venue's that
  is none of these is passed on as it is.
  galata-exec states a placement, an amendment and a single cancel itself;
  the venue's own word follows through the ledger. A cancel of every order
  names none, so each such order reads `open` until the venue's word on it
  arrives, a moment later.
- `type` is `limit`, `take_profit`, `stop_loss` or `twap`. A TWAP being
  sliced reads `running`, then `finished` once the venue ends it, and states
  its total `size`, its `minutes` and what its slices filled; the list gives
  its `remaining`. A take-profit or stop-loss
  that rests reads `waiting`, not `open`, and states its `trigger_price`.
  Once it triggers and fills it reads `filled`, with what filled and at what
  average price.
- A cancelled order says who cancelled it, `cancelled_by`: whoever
  galata-exec says it cancelled it for, or `venue`, with the venue's own word
  as `cancel_reason` (a stop whose position was closed elsewhere, for one).
- `filled` is the sum of its fills and `average_price` their size-weighted
  price, `null` while nothing filled.
- A refused order says who refused it, `refused_by`: `exec` (before it was
  signed, with the check as `reason`) or `venue` (with the venue's own
  reason). `last_refusal` is the newest refusal naming the order, a refused
  amendment of an order that still stands included.
- The list gives `as_of_ms`, the time of the ledger's complete set, and each
  open order's `client`, `client_order_id` (where galata-markets still holds
  the id it was placed under), `cloid`, `order_id`, `coin`, `side`,
  `remaining`, `price`, `type` and, for a waiting take-profit or stop-loss,
  `trigger_price`.
- No answer holds an address.

### The owner's clients act on any order no algo placed

The desk and the Telegram app (`desk`, `telegram`; `OWNER_CLIENTS` in
`galata_wire::exec`) amend and cancel **any** open order on a shared account
named for them, by the venue's id for it (`add-telegram-app`, design D7):
another client's, or one placed on the venue directly and synced by the
ledger. Every other client is refused (`403`): `mcp` acts on its own orders
alone, by its own ids.

```text
PATCH  /v1/exec/{venue}/{alias}/venue-orders/{oid}    amend    {price?, size?}
DELETE /v1/exec/{venue}/{alias}/venue-orders/{oid}    cancel
```

- **The order is found in the account's newest open-orders set**, as
  `/v1/accounts/{venue}/{alias}/now` lists it: its instrument, side, price,
  what is left of it, whether it is reduce-only, and whose it is. One the set
  does not list is `404`; a set that cannot be read is `503`.
- **An order bearing an algo's mark is never acted on** (`403`), whichever
  client asks: the answer names the algo, whose orders are stopped by pausing
  or disabling it, or by a halt.
- **An amendment is checked as the client's own would be**: the gates, the
  halt, the order and instrument limits, the price band, and the rate. A
  take-profit or stop-loss moves its trigger price alone, held to the mid's
  side and the instrument's tick. **A cancel is never refused by them**, a
  halt included.
- **An amended order keeps its own client id**: another client's stays that
  client's; one placed on the venue stays without one.
- **Each action is recorded**: the command on `exec.orders.<venue>.<alias>`
  names the acting client, the login the Telegram app acted for (`login`),
  and whose the order was (`of`: a client's name, or `venue`); galata-markets
  logs it. It is answered `202` with `{"oid", "of", "stored", "repeat"}`.
- galata-exec reads the order from the venue again before it signs, and
  refuses one that is gone or bears an algo's mark
  ([execution.md](execution.md#the-owners-clients-act-on-any-order-no-algo-placed)).
- `/v1/grants` states it as `execution.owner_orders`.

### Where and within what a client may trade

A named shared account includes `capabilities` version 1. Each of
`limit`, `protection`, `twap`, `managed` and `fok` reports its enforcement
mode or `unsupported`. Only a client with a TWAP limit sees native TWAP.
Missing metadata on an older server conveys no additional guarantee.
Limits, instrument checks, grants and halts still apply to each request.

`GET /v1/exec/accounts` answers a client granted real orders with every
execution account the deployment declares:

| Field | Says |
|---|---|
| `venue`, `alias` | The account. |
| `kind` | `shared`, or `algo`: only its algos place there. |
| `named` | Whether the configuration names it for the caller. |
| `halted` | galata-exec's own statement, from its report. `null` where the report cannot be read: unknown, never "not halted". |
| `guard` | galata-exec's guard on the account's venue, from its report: `checked_ms`, when it last checked, and `last_cancelled`, `{at_ms, orders}` when it last cancelled because galata-exec had stopped, `null` where it never has. `null` where no guard reports on the venue. |
| `limits` | Only where `named`: the caller's `order_usd`, `instrument_usd` and `price_band_pct` as decimal text, `orders_per_minute`, and `missing`, the limits not stated. While one is missing the client places nothing. |

These are the figures an order is refused by. A client is told its own limits
and nobody else's; a client not granted real orders is refused as forbidden.

## The listener admitted by tailnet login

The desk app holds no token. galata-markets serves a **second listener**
beside the token port (`tailnet-admission`, `crates/galata-markets/src/admit.rs`),
declared by `[markets.admitted]`. Tailscale Serve fronts it at the host's
tailnet name over HTTPS, and states for each request the login of the device
that made it. A login the configuration lists is served as the client `desk`,
whichever device it comes from. With no `[markets.admitted]` there is no second
listener, and nothing here applies.

```text
a device on the tailnet --HTTPS--> Tailscale Serve --loopback--> the admitted listener
                                   (states the login)            (admits, or refuses)
```

**Who is refused**, each told why and none told which logins are admitted:

| The request | Refused as |
|---|---|
| Did not come through Serve | answered only through Serve |
| Names another address, or states another origin | misdirected; a page of another origin |
| Presents a token | a token is not taken here |
| States no login: a tagged device | no login was stated |
| States a login that is not listed: another user, a shared-in device | this login is not admitted |

The token port reads no login: a request there with the owner's login and no
token is unauthorised, and one with a token is its token's client whatever
login is written beside it.

**Its `/health` is open and states the environment**, so that a desk can list
the deployments on the tailnet before it is admitted. Three fields and no
more: `service` (`galata-markets`), `environment` (the name `[markets.environment]`
gives, or `null`), and `trades_real_accounts`. The last is not a setting: it is
true whenever `[exec]` declares an execution account on a venue's main network,
whatever the environment is called. The token port's `/health` still answers
`ok`. `/v1/health`, open on the token port, is behind the login here.

**What the admitted login is granted: `GET /v1/grants`**, on this listener
alone (the token port has no such route: there a client's grants are its
token's). It answers the client the request is served as (`desk`) with each
grant it holds, read from the same lists and configuration the routes check,
so it cannot state a grant a route would refuse: `reads` (markets, accounts,
risk, paper), `writes` (watchlist, strategies, paper), `algos.switch`,
`execution.halt` and `execution.resume`, and `real_orders`, the venue and
alias of each shared account named for it. No limit figure, token, host or
address: the limits are `/v1/exec/accounts`'.

**What a caller on the host itself is.** The container publishes this listener
on the host's loopback alone, the one port that is: Serve proxies only to its
own machine. A process run under the host's own account can reach it, could
write the login header itself, and is treated as the owner; that account
already reads the vault. A container on the host is never admitted. It cannot
connect by the container network's gateway or by its own loopback. Through
Serve, by the tailnet name, it either cannot connect (Tailscale's Mac app) or
connects with no login stated and is refused (Homebrew's `tailscaled`: Serve
passes on the container's own address). A check at each deploy holds that,
asking the listener through Serve from a container when it connects.

**The watcher and the voice service, through it.** Each takes one bearer
token, and the desk holds none. So two prefixes on this listener pass the
desk's requests on, with a token galata-markets reads from the vault for each,
and hand the answer back as it came, a clip included:

| Asked here | Passed to |
|---|---|
| `/v1/watcher/<path>` | `[markets.forward] watcher`, `<path>`, with `GALATA_MARKETS_UPSTREAM_WATCHER` |
| `/v1/voice/<path>` | `[markets.forward] voice`, `<path>`, with `GALATA_MARKETS_UPSTREAM_VOICE` |

- **For `desk` alone, and on this listener alone.** The token port answers
  404 to both prefixes, whatever the token.
- **What crosses is listed.** Of a request: method, path, query, a body of at
  most 2 MiB, and `Accept`, `Content-Type`, `If-Match`, `If-None-Match`. Of an
  answer: status, body, and `Content-Type`, `ETag`, `Cache-Control`. No login,
  forwarding address or cookie reaches an upstream. `GET`, `PUT` and `POST`
  are passed on; another method is 405.
- **Which one is away is said.** Not declared, or declared with no token in
  the environment: 503, `... is not configured in this environment`. No
  connection in three seconds or no answer in eight: 502, `... is not
  answering`. An upstream that answers 401 or 403 has refused
  *galata-markets'* token, and that is what the desk is told, as a 502: it
  presented none, so signing in again would change nothing. Every other
  answer of an upstream, a refusal of its own included, is handed back
  unchanged.
- **Neither can hold galata-markets up.** The client is its own, nothing is
  tried twice, and a request an upstream never answers leaves every other
  route answering as before.
- **The launcher hands a token only where its address is declared**, and then
  requires it: a start with `[markets.forward] watcher` declared and no
  `GALATA_MARKETS_UPSTREAM_WATCHER` in the vault is refused by name. After
  declaring one, put the token in the vault and run
  `scripts/mint-service-tokens.sh`, so galata-markets' vault token may read it.

**Setting it up on a host**, once, and the check after every deploy:

```sh
# This machine's overlay declares [markets.admitted] (config/datawatch.toml
# describes it), with listen = "0.0.0.0:8781". The launcher publishes that
# port on loopback, from the same document the service reads; restart
# galata-markets for it.
# The Serve entry, tailnet-only. The same HTTPS port on every host, 8445, so
# a desk finds each environment by one rule.
tailscale serve --bg --https=8445 http://127.0.0.1:8781
# Serve fronts it tailnet-only, it answers, and no container reaches it.
scripts/admitted-listener-check.sh 8445
```

`scripts/admitted-listener-check.sh` exits non-zero when a container on the
host reaches the listener, through Serve or round it, or when the Serve entry
is open to the internet. A deploy it fails is stopped: with the Serve entry
removed, the listener answers nobody. Run it again after any update of
Tailscale or of `container`: that a container cannot reach Serve is how the
two behave, not something either promises.

Each refusal, and each write taken, is recorded in the service's log: the login
stated, the tailnet address Serve stated, the method and the path. Never a
query, a body or a header.

## Algos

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
POST   /v1/algos/{name}/enable                                                controlboard, operator, desk
POST   /v1/algos/{name}/disable   -> {cancelled, unacknowledged}              controlboard, operator, desk, mcp, telegram
POST   /v1/algos/{name}/pause     -> {changed, cancelled, unacknowledged}     controlboard, operator, desk, mcp, telegram
POST   /v1/algos/{name}/resume    -> {changed}                                controlboard, operator, desk;
                                                                              mcp, telegram: a paper algo only
PUT    /v1/algos/{name}/params  {set?, clear?} -> {params, changed}           controlboard, operator
PUT    /v1/algos/{name}/limits  {order_usd, instrument_usd, gross_usd, var_99_usd?, classes?, greeks?}
                                  -> {limits, changed, cancelled}             controlboard, operator
POST   /v1/algos/{name}/follow  {venue, ticker} -> {followed, added}          the algo itself
GET    /v1/algos/{name}/chains  -> {chains: [{venue, underlying, max_days, read_at_micros, options}]}
                                                                              the algo, account grant
```

- **galata-mcp stops an algo and never starts one** (`add-mcp-algo-switches`):
  `mcp` disables and pauses any algo, resumes one on a paper account, and is
  refused (403) enabling any algo or resuming one on a real account, which is
  resumed from the desk. Its changes are kept as made by `mcp`; galata-mcp's
  own record names the person behind each.
- **So does the Telegram app** (`add-telegram-app`): `telegram` stops as `mcp`
  does and is refused as `mcp` is. Each change it makes is kept as made by
  `telegram`, with the login it acted for.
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
- **An algo may have a VaR budget** (`add-algo-var-budget`): `limits.var_99_usd`,
  optional, a positive decimal string of US dollars. galata-markets reads its
  strategy's own 1-day 99% VaR from galata-risk's newest measurement (the
  part of its account and strategy, measured alone) at each placement and
  amendment. **While that VaR is over the budget, an order that would open or
  add to a position is refused (403, naming the VaR and the budget), as for a
  paused algo**; one that reduces the strategy's position is placed whatever
  its VaR, and a cancel is never refused. A measurement older than 15 minutes,
  or one that leaves the account unmeasured, refuses an add too ("its VaR
  cannot be read"); a strategy the measurement holds no part of has none.
  The budget is judged against the VaR before the order, so one order may
  take it past the budget; the next add is refused. Its resting orders are
  not cancelled when the VaR crosses the budget. Like the other figures, it
  is only lowered (or first stated) while the algo is enabled; raising or
  removing it needs the algo disabled.

  ```sh
  # A1 adds nothing while its own VaR is over $1,300 (the other figures as they are).
  curl -X PUT -H "$T" -H 'Content-Type: application/json' "$M/v1/algos/a1/limits" \
    -d '{"order_usd": "1000", "instrument_usd": "5000", "gross_usd": "8000",
         "var_99_usd": "1300"}'
  ```
- **An option is limited by its greeks** (`add-derive-algo-execution`). For
  the dollar limits, an option's worth is its delta-notional, |size × delta ×
  S|, at the venue's own delta and the underlying's index `S`, not its
  premium; a perpetual's is still its size at its price. `limits.greeks`
  states, per underlying, `delta_usd` (net delta), `gamma_usd` (gamma per 1%
  move) and `vega_usd` (vega per volatility point), each a positive decimal
  string of US dollars:

  ```sh
  curl -X PUT -H "$T" -H 'Content-Type: application/json' "$M/v1/algos/a1/limits" \
    -d '{"order_usd": "2000", "instrument_usd": "5000", "gross_usd": "20000",
         "greeks": {"BTC": {"delta_usd": "1000", "gamma_usd": "200", "vega_usd": "150"}}}'
  ```

  An underlying the scope's options and `<CCY>-PERP` perpetuals do not name
  is refused (422). An algo on a real account whose scope holds an option is
  enabled only with all three figures for each underlying it has options on
  (409, naming the underlying and the figure). Admission sums the strategy's
  options and perpetual of the underlying with the order, and refuses a
  figure past its limit unless the order takes it toward zero, so a hedge is
  always placed. A new option order needs the venue's pricing of it and the
  underlying's index no older than two minutes, else it is refused naming
  which; cancels always pass. Greek figures follow the same rules as the
  others while enabled: only a lowering is taken, and it cancels each resting
  order the new figure would refuse.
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
- **A scope entry may name an option chain** (`add-derive-algo-execution`):
  `{"venue": "derive-xyz", "chain": "BTC", "max_days": 30, "class": "crypto"}`
  admits every option of the underlying the venue's latest listing shows
  active and expiring within `max_days` at the time of an order. A chain on a
  venue with no options, without a horizon of a day or more, or on an
  underlying the venue lists no options on, is refused (422). It adds nothing
  to the watchlist: the algo follows each option it wants through `POST
  /v1/algos/{name}/follow`, by its own token, which adds an option the chain
  admits now to the watchlist as added by `algo:<name>` and refuses any other
  (422). `GET /v1/algos/{name}/chains` gives each chain's admitted options,
  for the algo and the account grant's clients. A chain's class is each
  option's it admits, and its underlying is one the greek limits name.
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

## Memory: jemalloc, and what it gives back

On Linux, galata-markets allocates with **jemalloc**, linked into this binary
alone (`adopt-markets-jemalloc`). It is jemalloc 5.3.0, from
`tikv-jemallocator` 0.6.1, pinned: 5.4.0 (from 0.8) gave memory back as well,
but peaked about 450 MB higher inside each burst. The other services in the
markets image keep the system allocator. Under bursts of large history answers
(a day of an account's `positions` is tens of thousands of rows), glibc kept
about 1 GB resident between bursts, even with `MALLOC_ARENA_MAX=2`. jemalloc
with the settings below returned to about 40 MB within seconds of answering
(`measure-markets-allocator`, measured on a copy, never on production).

**Its settings are compiled in**, from the workspace's `.cargo/config.toml`:

```text
background_thread:true   a thread of jemalloc's own returns freed pages while the service is idle
dirty_decay_ms:1000      freed pages go back to the system after a second
muzzy_decay_ms:0         and are not held in between
```

**It says what it runs with at start**, one line in its log:

```text
INFO galata_markets: allocator allocator=jemalloc 5.3.0-…, background_thread true, compiled with background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0
```

`background_thread true` is read back from jemalloc and is the proof the
compiled-in settings applied (jemalloc's default is off). A line saying
`compiled with no configuration`, or `background_thread false`, means a build
without `.cargo/config.toml`: do not deploy it. Two things fail in that case:
a test in `crates/galata-markets/src/allocator.rs`, and the image build itself.
`deploy/container/Containerfile.markets` copies `.cargo/` into its build stage
and runs the new binary once, refusing the image unless its first line reads
`background_thread true`. (The first build of this change left `.cargo/` out
of the image and ran jemalloc untuned. Its start-up line showed it before
anything was deployed.)

**To try other settings without a rebuild**, set `_RJEM_MALLOC_CONF` on its
container. jemalloc's symbols are prefixed `_rjem_`, so a plain `MALLOC_CONF`
is not read. Nothing sets it today.

**`MALLOC_ARENA_MAX=2` stays on its launcher line** (`scripts/run-service.sh`).
Once Rust allocates through jemalloc it governs almost nothing, but it means an
earlier image, rolled back to, runs exactly as it did.
