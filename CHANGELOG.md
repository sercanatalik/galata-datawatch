# Changelog

Every change to these crates that a user would notice, newest first. The format
is [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project
follows [Semantic Versioning](https://semver.org/spec/v2.0.0.html), with the
pre-1.0 rule that a `0.y` release may break the API and a `0.y.z` release does
not.

**One changelog, because the crates publish in lockstep.** `galata-wire`,
`galata-segments`, `galata-broker` and `galata-datawatch` share one version
from `[workspace.package]` and go to crates.io together
([RELEASING.md](RELEASING.md)). A changelog per crate is the right shape when
crates publish independently; these do not.

`galata-datawatch-vault` is `publish = false` and is not covered here. It
exists so the four above take no vault dependency.

## [Unreleased]

**The next release is 0.2.0, not 0.1.1.** `galata_wire::Instrument` and
`galata_datawatch::venue::Declaration` each gain public fields, which breaks a
struct literal written against 0.1.0, `VenueConfig::candle` changes type, and
both `ConnectionPolicy` variants gain `reply_secs`. `galata_wire::Fill`,
`Order` and `Margin` gain public fields for paper trading, the same kind of
break. `galata_broker::grants::Grant` gains `leaf_only`, the same again.

### Added

**One form for what happens on an account** (`add-normalized-trade-model`).
`galata_wire::booking` defines `Booking`: a fill, funding, a fee, an option's
settlement, a transfer, an opening balance or a correction, with the same signs
and identity rule for every venue. `Terms` states what an instrument is, so
nothing is read from its name, and `Attribution` holds the owning strategy
apart from the booking.

**Strategy P&L and risk now use bookings for every account**
(`add-normalized-trade-model`). Risk reads product terms and quantities from
`GET /v1/strategies/{venue}/{alias}/bookings` and checks the current positions.
Incomplete conversions withhold figures. The route now returns diagnostics
and risk positions. The old comparison fields and calculation have been
removed. Existing account selections are ignored. Upgrade Markets before
Risk. The reserved word `bookings` can no
longer be a strategy's name. `galata_wire::watchlist::Listing` gains `quote`,
the currency of a dex's perpetuals, a new public field.

**Positions and P&L by one rule, whatever the venue**
(`add-normalized-trade-model`). `galata_book::bookings::books` folds bookings
into each strategy's positions, in dollars, and `pnl` states a window's P&L
from two of them and the prices given for each: realised, the change in
unrealised, fees, funding and their total, by account, venue, strategy,
underlying or instrument. Venue marks give official P&L and a calculator's fair
values model P&L; the two ends of one window cannot mix them. A price that is
missing or over 60 seconds old, an unknown amount, a currency with no price or
an option awaiting settlement leaves the total out and is named. A fill the
venue took from the whole account, `Fill::forced`, falls on each strategy by
signed share.

**A book between two times, for a calculator** (`add-normalized-trade-model`).
`galata_wire::snapshot::Snapshot` holds a UTC window's opening and closing
positions, the bookings between them with what each changed, instrument terms,
and both ends' prices. It names what is missing and where a venue's position
differs. `galata_book::bookings::snapshot` builds one and `Snapshot::read`
refuses a version it does not know. [Its format](docs/position-snapshot.md) is
documented with an example. No service serves one yet.

**A fill states its RFQ and whether it was a transfer**
(`add-normalized-trade-model`). `galata_wire::Fill` gains `package`, Derive's
`rfq_id`, and `is_transfer`, set where Derive records a position moved between
subaccounts rather than a trade. The projected fills gain a column for each,
null for other venues and in older files. A row that states neither is
published byte for byte as before. New public fields break a struct literal,
which 0.2.0 allows.

**Derive option settlements are recorded** (`add-normalized-trade-model`).
The Derive ledger reads `private/get_option_settlement_history` once a day
after options expire, and more often while one is awaited. Each settlement is
an `Event::OptionSettlement`, in the new dataset `option_settlements`. In the
fold report an expired option now states its `basis` and `settlement`; its
`at_micros` is its expiry, not the snapshot that no longer held it. Until the
settlement is read it is awaiting settlement, and what it realised is unknown.

**A fill the venue restates is kept beside the first**
(`add-normalized-trade-model`). It is an `Event::FillRevision`, in the new
dataset `fill_revisions`; `fills` still holds each fill once, as first stated.

**A Hyperliquid send's fee names its token** (`add-normalized-trade-model`).
`galata_wire::LedgerUpdate` and the projected ledger updates gain `fee_token`.
A send stating a second fee, in a token the venue does not document, now
records no fee. `Event`, `Kind` and `Series` gain variants, which breaks an
exhaustive `match` and 0.2.0 allows.

**Execution contracts and account handover** (GAL-171 through GAL-182).
`galata_wire::execution` defines versioned intents, commands and reports.
Existing `galata_wire::exec` command schemas 1–4 retain their encodings.
Named clients can read execution capabilities on their shared accounts.
Order reports include ownership, lifecycle, enforcement mode and outage
behavior. A placement with an unreadable venue response requires
reconciliation. The [execution guide](design/execution-protocol.md)
describes the shared worker, managed controllers and rollout limits.
When an account is blocked, each cancellation its executor was retrying goes
back to the strategy that asked for it, as `withdrawal_released`.
`/v1/health` states a blocked account as a `recovery-blocked` finding, which
galata-watcher alerts.

**The owner's clients act on any order no algo placed** (`add-telegram-app`).
`PATCH` and `DELETE /v1/exec/{venue}/{alias}/venue-orders/{oid}` let `desk`
and `telegram` amend and cancel, by the venue's id, any open order on a
shared account named for them: another client's, or one placed on the venue.
An order bearing an algo's mark is refused, an amendment keeps the client
checks, and a cancel is never refused by them. `galata_wire::exec::Command`
gains `AmendOid` and `CancelOid`, written under the new `SCHEMA_OWNER` (4),
which galata-exec signs by the venue's id after reading the order from the
venue again; `OWNER_CLIENTS` and `PLACED_ON_THE_VENUE` are new. Adding
variants breaks an exhaustive `match` on `Command`, which 0.2.0 allows.

**Rolling PnL over 3h, 6h and 1d** (`add-telegram-app`). `GET
/v1/pnl/rolling` answers it for the book, each real account, each algo and each
position, marked to market:

- **A position's PnL:** realised PnL, fees and funding in the window, plus the
  change in its unrealised PnL from the window's start, marked by the
  one-minute candle then.
- **Sums:** accounts, the book and algos are the sums of their positions.
- **No mark:** a position with no mark is left out of every total and named.

**Conviction, a signal set by hand** (`add-telegram-app`). The desk and the
Telegram app set a value from −1 to +1, in steps of 0.1, on a watched
instrument. It lasts 1, 7 or 30 days, 7 by default, and every change is kept.
Any client reads it as `/v1/signals/latest?signal=conviction&horizon=static`.

- **galata-broker:** a `CONVICTION` key-value bucket (`KV_CONVICTION`,
  history 64), which galata-markets alone writes. It is applied at the
  broker's start.
- **galata-markets:** backs the bucket up in its state folder, and serves the
  `/v1/conviction` routes.

**A watched market the book holds stays on the watchlist**
(`add-telegram-app`). A remove is refused (`409`) when a real account holds a
position in the market, by the newest book-risk measurement, or rests an order
in it. A book that cannot be told, for example a measurement older than 15
minutes, refuses the remove as `503`.

**The Telegram app's client, `telegram`** (`add-telegram-app`). It is a new
galata-markets client with a token of its own. galata-markets refuses to start
without `GALATA_MARKETS_TOKEN_TELEGRAM`, so mint it before deploying.

- **Reads:** what the desk reads.
- **Algos:** it disables and pauses any algo and resumes a paper one. It never
  enables, and never resumes a real-account algo.
- **Accounts:** it halts an execution account and does not resume one.
- **Orders:** it places on the shared accounts named for it, under order-client
  number 3 in `galata_wire::client_id::ORDER_CLIENTS`.
- **Watchlist:** it writes it.
- **The acting-for login:** each `telegram` write names an admitted login in
  `Galata-Acting-For`, or is refused (403). The header is read from no other
  client. An algo's change history and a halt keep that login beside
  `telegram`.

**galata-mcp may stop an algo** (`add-mcp-algo-switches`). galata-markets
lets the `mcp` client disable and pause any algo and resume one on a paper
account (`STOP_CLIENTS`). Enabling stays with controlboard, operator and desk,
and `mcp` resuming an algo on a real account is refused (403): a resume lets
it add again, so it is resumed from the desk.

**A reboot with nobody present comes back by itself** (`unattended-restart`).
Four new jobs for `scripts/install-services.sh`:
- `vault-hosted` runs the hosted vault under launchd, in the foreground
  (galata-vault's `gv-container run`), so it starts at login and again
  whenever it stops. It starts sealed, which services don't mind: each reads
  `gv-server` with its own token. Installing it removes a vault container that
  `gv-container up` started; uninstalling it stops the vault.
- `container-system` starts Apple's container system at login and every five
  minutes if it is stopped. Until now the datawatch services came back only
  because the watcher's launcher happened to start it.
- `console-lock` locks the console once per session, after the automatic
  login, by sleeping the display (with screen lock `immediate`). Installing it
  locks the screen.
- `boot-report` waits up to five minutes for every kept-alive `com.galata.*`
  job, then writes `boot-report.json` into the watcher's data directory: the
  seconds until all ran, or each missing job with its refusal reason. The
  watcher sends it once per boot to the ops topic.

`install-services.sh --status` gains a HOST section that flags each setting a
reboot needs and only a person can make: automatic login as this user,
screen lock `immediate`, restart after power loss. A new run-once launchd
template (`deploy/launchd/com.galata.once.plist.in`) serves `console-lock`
and `boot-report`. See "After a reboot, with nobody here" in
docs/operations.md.

**A granted client's TWAP order on a shared account** (`add-exec-twap-orders`).
A client places the venue's own time-weighted order on a Hyperliquid shared
account (`type: twap`, `minutes`), held to a new optional limit, `twap_usd`,
at the newest mid; the venue slices it, within its own slippage cap.
`galata_wire::exec` gains `Command::PlaceTwap` and `Command::CancelTwap`
(schema 3), `TwapRecord`, `ClientLimits::twap_usd`, and `twap`/`minutes` on
an open order and an order update, which breaks a struct literal written
against them. `galata_broker` gains the `EXEC_TWAPS` bucket and an identity,
`exec-guard`, that reads it alone: its password must be in the vault before
the new authorization table is deployed. A restart leaves a running TWAP
running; a halt and the guard stop galata's, and leave one started by hand.

**Capture: a walked bar width resumes from the record, and the status states
the request weight spent** (`resume-walk-and-report-capture-weight`). On boot
each `walk_candles` width is asked, per instrument, from the newest closed bar
of it a fetched page in the record holds, and for its whole reach only where
none is found inside `cold_start_days`; every boot used to ask every width
whole. A newly watched instrument's walked widths are asked whole at the add.
A hole older than the newest held bar is no longer refilled at boot. The
status gains `requests` (weight in the last full minute and since start, by
purpose, the venue's refusals for pace, the allowance of the declared share)
and `walked` (what each ask was). `capture::Status` gains the public fields
`requests` and `walked`, which breaks a struct literal; `venue::Adapter` gains
`read_weight`, with a default. No config key is added.

**`galata-markets`: the tape as JSON** (`serve-tape-as-json`).
`/v1/tape/{kind}` takes `format=json` and answers the same rows as its Arrow
answer, oldest first and in the same columns, under `rows`: decimals as exact
strings, a null as `null`. The answer names the dataset, venue, ticker and
window asked for, and `bound` states where the tape ends for the venue, `null`
where it holds none of it. The window and row limits apply to both forms.
Without `format`, or with `format=arrow`, the answer is the Arrow IPC stream it
was; any other format is refused, naming the two offered. It is there for a
client with no Arrow reader, the desk's funding-rate chart first.

**`galata-broker`: a development broker fed from production's**
(`feed-dev-from-production-markets`). The grant table gains `dev-feed`
(`grants::dev_feed`, `grants::DEV_FEED`), the identity a development broker
dials production's as a NATS leaf node. It may receive `markets.>`,
`listings.>` and each venue's `status.<venue>`, may publish nothing, and is
admitted on the leaf port alone: `Grant::leaf_only` renders
`allowed_connection_types: ["LEAFNODE"]`. A leaf-node `authorization {}`
block takes no permissions, so the leaf's grant is a user of the main table.
`tests/dev_feed_leaf_live.rs` proves each direction on two running brokers.
The deployment side (`var/deployment.toml`, the `tape-copy` job) is in
`docs/operations.md`, "Production and development".

**`galata-algo`: order handling for every algo** (`add-algo-order-tracking`).
Four new modules, each plain state that acts only inside a call the algo
makes: `tracked`, one order followed from sent to ended, with the stuck
checks (never acknowledged, cancel unconfirmed, crossed and not filled) and
one rule for an order's end on paper and on a real account; `slot`, one
wanted order kept in place, replaced only once its cancel is confirmed;
`target` and `exits`, a position brought to a size by immediate orders, and
the stop, take-profit, trailing stop and time limit that say when to close;
`sizing`, valid prices, sizes on the step, ladders of levels and an advisory
check against the limits in force. No existing type or behaviour changes.

**Health states a resync of an algo's position** (`alert-on-algo-resync`).
The newest resync galata-exec reports for each algo's coin is a finding of
kind `resynced`, `exec:<venue>/resynced/<alias>/<coin>/<time in ms>`, that
lowers no state and stands for a day at most. It holds no size and no price.
A reader that treats an unknown kind as a fault must learn the kind first.

**`galata_wire::costs`: each venue's fee rule and funding rule, in one place**
(`add-algo-market-helpers`). The base fee table the paper venue charges moves
here from `galata-paper`, figures and sources unchanged, with how each venue
states and pays a perpetual's funding beside it. The algo runner reads the
same table: `ctx.fees(venue, ticker)` and `ctx.funding(venue, ticker)` give
an algo its instruments' fee rule and newest funding in every callback, and
`galata_algo::costs` computes an order's fee, the least distance that pays
for an entry and its exit, and the funding a position pays next. A fee an
algo estimates is the fee its paper fill is charged.

**An algo's scope may name an option chain** (`add-derive-algo-execution`,
phase 2). `{"venue": "derive-xyz", "chain": "BTC", "max_days": 30}` admits
every listed, active option of the underlying expiring within the horizon at
the time of an order, with no restart as options list and expire. The algo
follows the options it wants with `Ctx::follow`, which galata-markets adds to
the watchlist (`POST /v1/algos/{name}/follow`), and is handed its chains'
listings by `Algo::on_listing` and `Ctx::chain_options` (`GET
/v1/algos/{name}/chains`). The runner's market window widens as it follows.
In `galata_algo::core`, `Input` gains `Followed` and `Listing`, and `Out`
gains `Follow`, which breaks an exhaustive match on either.

**A Derive perpetual can be watched on its own** (`add-derive-algo-execution`,
phase 2). Derive's capture publishes the venue's perpetuals as a listing under
the part `main`, a Derive set may hold `<CCY>-PERP` (declared or followed from
the watchlist), captured once with its underlying's index whether or not an
option of it is, and the watchlist adds `{"venue": "derive-xyz", "ticker":
"BTC-PERP"}` as any perpetual. Derive's watchlist candidates list its
perpetuals beside its underlyings, and an algo on a Derive account may hold
its hedge's perpetual in scope. A declared `BTC-PERP`, refused until now,
loads.

**Options are limited by their greeks** (`add-derive-algo-execution`, phase
2). A real algo order on an option is worth its delta-notional at the venue's
own delta, an algo record's `limits.greeks` states per-underlying net delta,
gamma per 1% and vega per point in US dollars, and an algo with options in
scope is enabled only with them. Admission refuses an option order whose
venue pricing or underlying index is more than two minutes old. In
`galata_wire::exec::checks`, `View` gains `pricing`, `marks` and
`now_micros`, and `AlgoLimits` gains `greeks`, which breaks a struct literal
written without `..Default::default()`.

**A stopped Tailscale is started again** (`scripts/tailnet-up.sh`, the
`tailnet` service)

- `scripts/install-services.sh tailnet` loads a launchd job that runs
  `scripts/tailnet-up.sh` every ten minutes and once when loaded: it does
  `tailscale up` when Tailscale reports `Stopped`, and nothing in any other
  state. Every service answers on the tailnet address, so a stopped Tailscale
  took the whole deployment off the air for 68 minutes on 2026-12-07 with
  each service still shown as running. To stop Tailscale on purpose, remove
  the service first (`--uninstall tailnet`).
- `tailscale up` is run bare and bounded by the script, not with
  `--timeout`: a Tailscale with settings that are not the defaults refuses
  `up` with any flag, so the first version could not have started it.
- A Tailscale that reports `Running` while its address does not answer is
  restarted (`down`, then `up`): when galata-markets answers `/v1/health` on
  its container's own address and not on the tailnet address, twice. Seen on
  2026-12-07, when the live algo could read no signals for minutes. When
  galata-markets answers nowhere, or is not running, nothing is done.

**A coin one algo trades follows the venue** (`galata-exec`, `galata-algo`,
`galata-markets`, `resync-algo-to-venue`)

- On an algo account, a coin in exactly one algo's scope is that algo's.
  galata-exec's strategy window books a fill of an order placed by hand in it
  to the algo's strategy at the fill's price, sets the algo's position to the
  venue's size and entry where a difference has lasted `adopt_after_ms`, and
  moves a hand holding to the algo when the coin becomes its own. No order is
  sent. A coin two algos trade, or none, is adopted as the hand's as before.
- The strategy's position set gains `resynced` (coin and time, left out while
  empty): `galata_wire::exec::window::Positions` gains a public field, which
  breaks a struct literal. galata-exec's report gains `resyncs` per account
  (algo, coin, time, and `fill` or `adoption`).
- `Algo::on_resync(ctx, instrument, book)`, with a default that does nothing, is
  called after the position set, once per resync newer than the algo's last
  start. `Book` gains `resynced`, `galata_algo::core::Input` gains
  `Resynced`, and the runner's report gains `last_reset`.
- galata-markets' strategy drill-down attributes by the same rule, above any
  override, and refuses a move of an opening holding in an algo's instrument.
- `galata_wire::ownership` holds the rule for both.

**A position held by hand on an algo account is adopted, not mismatched**
(`galata-exec`, `galata-datawatch`, `adopt-hand-positions-on-algo-accounts`)

- galata-exec's strategy window keeps the hand's position per coin on an algo
  account: no algo's stated fills, and any difference from the venue's
  position that has lasted `[exec.<venue>] adopt_after_ms` (60 s by default;
  `0` never adopts, and restores the old behaviour). An adopted coin is no
  longer `mismatched` and takes algo orders again. No order is sent and
  nothing is stored. Before this, a hand position on an algo account stopped
  new algo orders on its coin until it was closed.
- galata-exec's report gains `hand` (coins) and `adoptions` (coin and time)
  per account, each left out while empty.
- The deployment's health states `exec:<venue>/adopted/<alias>/<coin>`, a
  finding of kind `adopted` that lowers no service's state.

**Liquidations and transfers are recorded, on both venues**
(`galata-wire`, `galata-datawatch`, `galata-markets`,
`capture-liquidations-and-transfers`)

- `galata_wire::Event::Liquidation` and the `liquidations` kind and series
  (`Liquidation`, `LiquidationEntry`, `LiquidationPhase`): a liquidation with
  the venue's own figures and the signed change in each balance. Hyperliquid's
  is made from the fills that carried it out and names their trade ids;
  Derive's is an auction's opening and each taking, read from
  `public/get_liquidation_history`, at the events cadence and at once after a
  snapshot that states a liquidation or a maintenance margin below zero.
- `galata_wire::LedgerUpdate::direction` (`Direction`): `in` or `out` of the
  account wherever the venue's answer says, and a nullable `direction` column
  at the end of the projected `ledger_updates`. A struct literal written
  against the type without it no longer compiles. Hyperliquid's deposits,
  withdrawals, transfers and vault moves now state their `amount`.
- Derive's deposits, withdrawals and transfers are recorded as ledger updates
  under each subaccount, a counterparty by alias or keyed fingerprint, with
  their reach on the status surface.
- The fold applies a liquidation's takings to its books, checks Derive's
  position snapshots against them, closes an option that expired, and reports
  `net_transfers` per token and the derived `value_less_net_transfers`.
- galata-markets serves `/v1/accounts/{venue}/{alias}/liquidations` and
  streams each liquidation once.
- `AccountVenue::wallet_history` takes the wallet's bound subaccounts, and
  `Ask` gains `TransferHistory` and `LiquidationHistory`.

**The tape's closed receipt days of candles are merged nightly**
(`galata-compact --tape-receipt-days`, `galata_datawatch::tape::compact_receipt_days`,
`compact-tape-candles`). Capture's history walk re-files every old date's
candles on each receipt day, so each of about 2,300 candle partitions gained a
segment a day: 27,540 files on 2026-12-05. The 00:40 projection run now merges
each venue's segments received more than seven days ago into one per
partition, sorted as the writer sorts and labelled with its first and last
receipt day (`galata.source_day_last`, new). On a copy of the live tape it
merged 11,438 segments into 2,291 in 26 s, and every candle answer compared
was identical. A replacing rebuild removes a merged segment only when it
re-derives all of its days, and refuses a range splitting them
(`RebuildError::SplitsMerged`).

**A shared account: orders placed by a client on an account the owner also
trades by hand** (`galata-wire`, `galata-exec`, `galata-markets`,
`add-exec-shared-accounts`)

- `[exec.<venue>] shared` names the accounts the owner also trades outside
  galata, the master among them, and `[exec.<venue>.clients.<name>]` each
  client's accounts, `order_usd`, `instrument_usd`, `price_band_pct` and
  `orders_per_minute` (`galata_wire::shared`: `Shared`, `ClientTable`,
  `ClientRules`). No algo places on a shared account, and no client on an
  algo account.
- galata-exec signs for the master with no vault. On a shared account it
  touches only the orders whose client id bears a galata mark
  (`galata_wire::client_id`: `ClientId`, `Placed`), at its start cancel, on a
  halt and in the guard; it asks for no venue cancel deadline there; and it
  reconciles against the position recorded at start plus every fill since.
- `galata_wire::exec::checks::check_client`, with `ClientLimits` and
  `ClientView`: the gates, the order limit, the instrument limit against the
  account's position, and reduce-only against the account, run by
  galata-markets and again by galata-exec. `ledger_untrusted_shared`: a
  shared account is refused for a ledger stream that is down, never for how
  far back its fills reach.
- A client's outcomes are published under `strategies.<venue>.<alias>.
  client-<name>.<kind>` (`exec::window::CLIENT_KINDS`), with a new kind,
  `order_updates` (`exec::window::OrderUpdate`). `client-<name>` is refused
  as a strategy's name.
- galata-markets gains the client `mcp` (`GALATA_MARKETS_TOKEN_MCP`, without
  which it refuses to start): account, risk and paper reads, paper writes,
  and real orders on the shared accounts named for it, through
  `/v1/exec/{venue}/{alias}/orders`, with a price band against the newest
  mid and a rate. `GET /v1/exec/{venue}/{alias}/orders` and
  `.../orders/{client_order_id}` read what became of a client's orders. An
  algo's record naming a shared account is refused.
- galata-exec's report states each account's `kind`, and no longer a
  refusal's reason, which may name an order's worth or a limit: it is on the
  strategy window's refusals and in the log.
- **Breaking:** `galata_wire::exec::Message` gains `client`, and `Place` and
  `Command::Amend` gain `venue_reduce_only`; each is absent from a stored
  command and defaults, so `SCHEMA` stays 1.

**An algo declares params, and galata-markets keeps their values**
(`galata-wire`, `galata-algo`, `galata-markets`, `add-algo-params`)

- `galata_wire::params`: `ParamSpec` (a kind, default, range or list, unit,
  group, help, `per` algo, class or instrument, `applies` live or at start,
  `riskier` higher, lower or neither), `check_declaration`, `resolve`,
  `unfit` and `moves`.
- `Declared::with_params`; `Ctx::param`, `Ctx::param_for`, `Ctx::class` and
  `Ctx::limits_for`. A declaration that contradicts itself refuses the
  runner's start. The runner's report gains `params`, the declaration and
  the values in use. A scope entry may state its asset class; a class change
  restarts the runner like any scope change. The example algo declares
  `log_every`. **Breaking:** `galata_algo::core::Record` gains `params`, and
  its `limits` is a `RecordLimits` (the defaults and each class's figures);
  `Ctx::limits` still gives the defaults.
- `PUT /v1/algos/{name}/params` for `controlboard` and `operator`. Values
  are checked against the newest declaration a runner reported, kept in
  `var/state/algo-params-declared.json`; while the algo is enabled only a
  change that lowers its risk is taken. `GET /v1/algos` serves
  `status.params`. Records and scope entries gain `params` and `class`,
  empty where a stored record has none.
- **Limits by asset class.** `limits.classes` gives a class of the scope its
  own `order_usd` and `instrument_usd`; galata-markets and galata-exec check
  each order against its instrument's class (`exec::checks::AlgoLimits`,
  `algo_limits_of`, `check_algo`). `PUT /v1/algos/{name}/limits` for
  `controlboard` and `operator`: while the algo is enabled only a change that
  raises no figure is taken, and the resting orders the lower figures refuse
  are cancelled. **Breaking:** `Exec::set_limits` takes `AlgoLimits`.

**An algo can be paused** (`galata-markets`, `galata-algo`, `add-controlroom-algos`)

- `POST /v1/algos/{name}/pause` and `/resume`, for `controlboard` and
  `operator`. A paused algo stays enabled and may only reduce its position:
  an order on the side opposite to its strategy's position in the instrument
  and no larger than it is placed, any other is refused as paused (403), and
  a cancel is always taken. The pause cancels the algo's resting orders that
  would open or add to a position and leaves those that reduce one; it closes
  nothing. Each order is judged alone. Disabling clears the pause. Records
  gain `paused`, false where a stored record has none; each pause and resume
  is kept on `ALGO_CHANGES`.
- `GET /v1/algos` and `GET /v1/algos/{name}` give each algo's `status`: its
  runner's run, phase, last order and last failure, its service's recent
  starts, whether the report is `fresh`, `stale` or `never` written, and
  whether the runner `follows` its record. `[markets]
  algo_report_allowance_secs` (30) says how old a fresh report may be.
  `galata_markets::Markets` and `Settings` gain public fields for it.
- `GET /v1/algos/{name}/activity[?epoch=N]` gives an algo's fills, orders
  placed, orders refused and declared counters for 24 hours, 7 days, 30 days
  and its account's epoch. Orders are counted as they are answered and
  counters sampled from each runner's report, both kept in
  `var/state/algo-activity.jsonl`; a period reaching before counting began
  gives `null`, with the time it began.
- A runner's report, `algo-<name>.json`, gains `paused` and `counters`, and is
  written every 10 s though nothing changed. An algo declares counters with
  `Declared::with_counters` and adds to one with `ctx.count`; `ctx.paused()`
  says whether its record is paused. `galata_algo::core::Record` and
  `galata_markets::algos::Record` gain a public `paused` field.

**Each asset class's state, every three hours** (`galata-signals macro`, `add-macro-signal`)

- `macro` at horizon `3h` gives `crypto`, `equities`, `commodities`, `bonds`
  and `usd` each an `r3`, an `r24`, a `score` and a `state` of -1, 0 or +1,
  from the oracle prices of the Hyperliquid perps `[macro.3h]` declares for
  it. The 24-hour change carries 70% of the score and the last three hours
  30%, each divided by its own threshold first.
- `bonds` is in basis points of yield at a threshold of 2.8 bp, so a day's
  move of 4 bp alone leaves neutral: +1 is yields
  up and -1 yields down, bond prices up (the `para` dex's `10Y` and `30Y`
  yields differenced, with `TLT`'s price change inverted and scaled by an
  estimated duration), and `usd` is a DXY-weighted proxy of EUR, JPY and
  GBP that reads +1 when the dollar is stronger.
- A class with a market that has no oracle print in the 15 minutes before the
  asof, or before 3 or 24 hours earlier, is written absent, naming the market
  and the time. Served through `/v1/signals/latest` with the class as the
  instrument.
- `config/datawatch.toml` pins the markets it reads off the main dex, so the
  signal does not depend on the shared watchlist.

**Candles of a sampled series** (`workspace-option-panels-and-charts`)

- `GET /v1/candles` takes `series=mark` or `series=iv`, and builds the bars
  from an instrument's sampled mark (`marks`) or implied volatility
  (`option_pricing`) instead of captured candles: for a Derive option, which
  the venue gives no candles for. Each minute's samples become a 1m source
  bar, so a sampled bar is aligned, counted and marked complete or not as a
  captured one is; a minute with no sample is never filled. A sampled bar
  states no volume and no trades. Gaps are read from the venue's own captured
  series (`quotes` for Derive, `funding` for Hyperliquid's mark). A series not
  offered, or not recorded at the venue asked, is refused by name. A request
  without `series` is answered as before.
- `tape::bars::Sources::from_samples` folds a sampled column into 1m source
  bars.

**An algo is handed every step of a forecast**

- `galata_algo::SignalRow` gains `h` and `target_micros`, as galata-markets
  answers them; `None` where it gives none.
- The runner hands a row once per new `asof` **and step `h`**. Before, a
  forecast of several steps (`jump_risk` 1h, 72 rows per `asof`) reached the
  algo as one arbitrary row per run, with nothing to say which hour it was
  for. A signal of one step is handed as before.

**Hyperliquid's spot pairs, named and marked** (`summary-algo-windows-usd-trades`)

- Hyperliquid's capture reads `spotMetaAndAssetCtxs` with each dex's `meta`,
  at its start and every five minutes, archives it as any reference answer,
  and publishes the venue's spot pairs on `listings.hyperliquid.spot-pairs`:
  each pair's venue name (`@107`), its base and quote tokens by name, active,
  and its mark as printed. A failed read publishes nothing, so the broker
  keeps the last.
- `galata_wire::watchlist` gains `SpotListing`, `SpotPair` and
  `SPOT_PAIRS_PART`. A spot listing never parses as a `Listing`, so a reader
  of listings that predates it passes it over. `Adapter::spot_listing` is new,
  `None` by default.
- galata-markets serves `GET /v1/spot-pairs/{venue}`, behind a client's token,
  from the latest spot listing on the bus, with when the venue was read; 404
  naming the venue where none has been published.

**The watcher reads paper accounts** (`add-algo-trade-alerts`)

- `watcher` joins the clients granted paper reads, so galata-watcher can
  follow each algo's paper account and post its trades. It is still refused
  every paper write.

**An algo reads its instruments' terms** (`add-algo-instrument-terms`)

- `galata_algo::Ctx::terms(venue, ticker)` gives the size step, minimum size,
  minimum notional and tick of each instrument the algo declares. The runner
  reads them from galata-markets (`/v1/instruments/{venue}/{ticker}`) at its
  start, and replaces them with each newer instrument message on the market
  window; it starts without them where galata-markets has none.

**An algo's scope** (`add-algo-scope`)

- An algo's record carries a `scope`: the instruments it may trade, each a
  venue and galata's ticker (with the dex where the venue has several),
  across venues and possibly empty. `PUT /v1/algos/{name}` validates it and
  adds each entry nobody follows to the shared watchlist; one the watchlist
  refuses refuses the change. A record without a scope reads as empty.
- galata-markets refuses an algo's placement or amendment outside its scope
  as `out_of_scope` (403), by venue and ticker, before its rate is counted;
  cancels are never refused for scope. The paper order state answer gains
  `instrument_venue`, `ticker` and `dex`.
- **A paper account's order, fill and position rows name the venue their
  instrument trades on**, as `instrument_venue`: `galata_wire::Order`,
  `Fill` and `Position` gain it (optional, left out of a real ledger's rows,
  whose venue is the account's), galata-paper states it, and the account
  projection keeps it as a nullable column at the end of `fills`,
  `positions`, `orders` and `order_updates`, files written before reading it
  null. The same ticker is on more than one venue (`BTC` on Hyperliquid and
  Robinhood Crypto). galata-markets' strategy drill-down and galata-risk name
  a paper holding by it (`galata_book::holdings::stated_paper_venue`), and by
  its name only for older rows.
- **`galata_algo::Algo::declare` takes the algo's `Scope`** (breaking for
  algo code): the algo declares the kinds it wants of its scope's
  instruments, and may read others besides. The runner refuses an
  out-of-scope order before sending it, handing the refusal to `on_refused`,
  and restarts when its record's scope changes. The example algo reads its
  scope's quotes.

**Each strategy's risk** (`add-strategy-risk`)

- galata-risk states each strategy's VaR alone and its share of the book's
  VaR (galata-quant 0.5.0's `var::grouped`), with what no strategy accounts
  for as `unattributed` and the diversification, in the measurement it
  publishes: `strategies`, `unattributed`, `diversification_usd` and
  `strategies_unmeasured`, optional under schema 3.
- **Paper accounts are measured apart.** galata-risk reads each paper account
  and publishes its measurement under `risk.paper.<alias>.figures`, with its
  strategies and no limits; it never enters the real book, which it did not
  before either. galata-markets serves it as `/v1/risk/paper/{alias}` to the
  clients granted risk data and paper reads.
- The strategy drill-down states each factor's signed `units`.

**Algos on paper** (`add-algo-runner`)

- `galata-broker`: the `ALGOS` key-value bucket (`KV_ALGOS`), each algo's
  record, and the `ALGO_CHANGES` stream (`algos.changes.>`), every change to
  a record, kept for good. galata-markets writes both and nobody else does.
- `galata-broker`: the `algos.` root and the `algos` identity, shared by every
  algo runner. It reads the market and account windows and the algo records
  through consumers of its own and publishes nothing.
  `config/nats-authorization.conf` gains the `algos` user, so the broker's
  start needs `GALATA_BROKER_PASSWORD_ALGOS` in the vault.
- `galata-markets`: the algo registry, `/v1/algos` (create, change, delete,
  enable, disable and every change kept). A record ties an algo to one
  strategy, one paper account and its token's SHA-256, and starts disabled.
  Disabling cancels the algo's resting orders and keeps its positions.
- `galata-markets`: algo clients, `algo:<name>`, known by their token's digest
  in the registry, so adding, rotating or removing an algo restarts nothing.
  An algo may place, amend, cancel and read only its own account's orders
  under its own strategy, while enabled, within `[markets]
  algo_orders_per_minute` (60) placements and amendments a minute.
- `galata-markets`: `/v1/signals/latest`, the newest computed signals for any
  token, answered from a cache refreshed from the tape's new segments.
- `galata-markets`: `access::Client` holds an owned name. **Breaking** for
  code that matched on `Client(&'static str)`.
- `galata-datawatch`: `Config` accepts a `[markets]` table, held as written
  for galata-markets; the health judgement says when galata-markets does not
  follow the algo records.
- `galata-algo` (new, not published): the algo runner. A private repository
  implements `Algo`, registers its algos and calls `galata_algo::main`.
- Deployment: `run-service.sh algo <name>`, `install-services.sh
  algo:<name>`, `scripts/algo-token.sh`, a read token per algo from
  `mint-service-tokens.sh`, and a refusal of any start whose stated memory
  limits together exceed the machine's (`reserve` counts the containers
  outside this repository). `check-algo-names.sh` fails if a deployed algo's
  name is in a tracked file.

**Valuation in one place** (`consolidate-valuation`)

- **`galata-book`** (new, not published): what a holding is a holding of (its
  risk factor, leg and units, and the `[risk_assets]` table, moved from
  galata-risk), a Hyperliquid spot pair named by its token, and how fills
  become positions in exact decimals (average cost with unknown entries, the
  signed-share split, a period's difference). galata-risk, galata-markets and
  galata-paper use it.
- galata-risk values its book with galata-quant 0.4.0's `valuation` (the
  fold, USD greeks, stress losses, implied discounts, moved there unchanged);
  its published measurement is unchanged, held to a golden recording.
- **Fixed**: a strategy's exposure now names each holding's factor as the
  book's risk does. A Derive perpetual was stated under `BTC-PERP` rather
  than `BTC`, and a wrapped token under itself rather than the asset it wraps.
  Exposures are stated to the cent. galata-markets reads `[risk_assets]` and
  refuses to start on a malformed one.
- galata-paper's position accounting is galata-book's; fills, positions and
  checkpoints are unchanged.

**Real accounts attributed** (`attribute-real-accounts`)

- galata-markets attributes real accounts (Hyperliquid, Derive) as it does
  paper ones, over their whole history: `not_yet_attributed` is gone. What a
  real account's fills do not explain is an **opening holding** per
  instrument, under `opening` until moved, as a whole, with
  `PUT`/`DELETE /openings/{ticker}` and its history.
- An override may name an order by the **client id** it is placed with
  (`/client-ids/{client_id}`), set before the order exists; an order id's
  override wins over it.
- `?period=24h|7d|30d|all` on the list and strategy routes: realised PnL, fees
  and funding over the period, by the whole history's average cost.
- Hyperliquid spot is its own instrument, `<TOKEN>/USDC`, a pair resolved to
  the token its buys paid fees in. A fee paid in the token bought counts
  against the holding and in USD.
- The drill-down's cache follows each account's own subjects, so another
  account's snapshots no longer refold it.
- `strategies_live`'s paper test waits for the position's mark before reading
  its figures (it read too early about one run in six).

**Strategy attribution** (`add-strategy-attribution`)

- `galata-broker`: the `STRATEGIES` key-value bucket (`KV_STRATEGIES`, 64
  changes kept per key), one key per order whose strategy was moved; only
  galata-markets may write it.
- galata-markets serves `/v1/strategies/{venue}/{alias}`: a paper account's
  executions folded per strategy and instrument (positions, average entry,
  realised and unrealised PnL, fees, funding split by signed share, exposure
  by risk factor), down to each fill; and moves, list moves and renames of
  orders between strategies, for `controlboard` and `operator`. A real
  account is refused as `not_yet_attributed` for now.

**Paper trading** (`add-paper-trading`)

- **`galata-wire`**: `Fill::fill_model` (`touch`, `trade_through`,
  `settlement`), `Order::strategy`, `Order::reason`, and
  `Margin::below_maintenance` and `Margin::margin_model`. Each is optional,
  defaulted when absent, and left `None` by a venue's own rows: absent means
  the venue stated it. An envelope published before them still decodes.
- **`galata-wire`**: `paper`, the paper order stream's commands (`Message`,
  `Command`, `Place`, `OrderType`, `TimeInForce`, `SCHEMA`), shared by
  galata-markets, which publishes them, and galata-paper, which executes them.
- **`galata-broker`**: the `PAPER_ORDERS` stream (`paper.orders.>`, seven days,
  a ten-minute duplicate window), its root `paper.` in `ROOTS`, the identity
  `paper` (`GALATA_PAPER`, inbox `GALATA_PAPER_INBOX`), which may publish only
  `accounts.paper.>` and read the market window and the paper order stream,
  and `galata-markets`' right to publish `paper.orders.>`. `PAPER_VENUE` names
  the venue, and `grants::table` refuses a ledger by that name. `Stream`
  gains `duplicate_window`.
- **`galata-datawatch`**: the ledger projection's `fills` gain `fill_model`,
  `margin` gains `below_maintenance` and `margin_model`, and `orders` and
  `order_updates` gain `strategy` and `reason`, each nullable and appended
  last.
- **`galata-paper`** (unpublished): the engine that executes paper orders
  against the market window and publishes paper accounts; see the README's
  "Paper trading".


**The shared watchlist** (`dynamic-watchlist-on-bus`)

- **`galata-broker`**: the `WATCHLIST` key-value bucket (stream `KV_WATCHLIST`)
  and the `LISTINGS` stream (`listings.<venue>.<part>`, the latest per part)
  join the stream table. Grants: galata-markets alone puts and deletes
  watchlist keys; each capture watches the bucket on its own inbox
  (`capture_inbox`) and publishes its own venue's listings. `listings.` is a
  subject root. `WatchlistWatch` gives one venue's entries as a snapshot, then
  each change.
- **`galata-wire`**: `watchlist` — `Entry`, `Listing`, `Listed`, `Change`, the
  key form `<venue>.<dex>.<name>`, and Derive's option names composed from
  their terms with the strike kept a decimal string.
- **`galata-datawatch`**: Hyperliquid's and Derive's captures follow the
  declared (pinned) set plus the watchlist's entries, live: a change rebuilds
  the adapter and hands over to a connection subscribed with the whole set,
  so the instruments that stay see no gap. An entry is subscribed only when
  the venue's own latest listing shows it active. A removed instrument leaves
  with the reason `removed`, its silence no gap; an added one's history is
  walked from the cold start. Each capture publishes its venue's listing:
  Hyperliquid's from `meta` every five minutes, Derive's options from
  `public/get_all_instruments` every thirty. Status gains `watchlist`,
  `subscription_limit` and `subscriptions_per_instrument`.
  `Session::rotate_now` hands over at once on any venue.
- **`galata-markets`**: `/v1/watchlist` (read, add, remove), its live stream,
  and the candidates to add — a venue's perpetuals by dex, an underlying's
  expiries and strikes. Adds are decided from the bus alone and need the
  watchlist grant (`controlboard`, `operator`). `/v1/prices` also states an
  instrument's top of book with sizes, its mark's index and open interest,
  and an option's implied volatilities and greeks.

**`galata-risk`** (new, not published)

- **The book's risk across every venue** (`add-risk-controls`): reads every
  account's positions, prices and daily candles from galata-markets alone,
  nets positions by factor (a Derive option by its stated delta, per
  contract), measures galata-quant's EWMA Σ over the held factors and the
  1-day VaR at 99% with each factor's component and share, evaluates the
  three limits in the overlay's `[risk]` (`within`, `breached` with a 95%
  recovery band, `unmeasured` naming why), and publishes each measurement to
  `risk.book.figures` and each change of a limit's state to
  `risk.book.limits` as broker identity `risk`. Runs from the markets image;
  `--print-once` measures once with no bus.

**`galata-markets`**

- **`/v1/risk` and `/v1/risk/live`** (`add-risk-controls`): the newest
  measurement, and every measurement and limit change as server-sent events
  resumable by `Last-Event-ID`, from the `RISK` stream, to the clients
  granted risk data. `risk` is a client, and is granted account data.

**`galata-broker`**

- **BREAKING: the `risk.` root** (`add-risk-controls`): `ROOTS` gains
  `risk.` (now `[&str; 4]`); `grants::table` grants `risk` publishing under
  `risk.>` and its own inbox alone, and galata-markets consumers and the
  newest-message read on the new `RISK` stream (`risk.>`, seven days).
  `GALATA_RISK`, `GALATA_RISK_INBOX`, `streams::RISK_STREAM`.

**`galata-datawatch`**

- **BREAKING:** `config::Config` gains `risk`, the `[risk]` table held as
  written for galata-risk alone, which a struct literal must name.

**`galata-signals`** (new, not published)

- **The EWMA covariance in Rust** (`add-galata-quant`): `galata-quant-signals
  varcov` computes `varcov`'s EWMA horizons (30m, 1d, 1w) and their beta,
  absorption, surprise and turbulence from the tape's candles with
  galata-quant (by git tag), and commits them through `signals::write` — the
  same rows `py/signals` writes, held to it on the record to 2.2e-15. A run
  already on the tape is refused, and the cursor is read again under the
  tape's exclusive hold, so two runs at once store a horizon once: the cause
  of 2026-11-18's overlapping segments, one run committed three times. The
  lane's image registers it as `derive-the-covariance`. `deny.toml` allows
  galata-quant's repository as the one git source.
- **A horizon declares its instruments, and a short joint is absent**
  (`add-galata-quant` D9). `signals.toml` may name a horizon's
  `instruments`; `varcov.30m` covers BTC, ETH, HYPE, CL, XYZ100, GOLD and
  NVDA, since a thin market in its universe left no joint return at all. The
  cursor is the newest close any covered instrument has a return at; a close
  the joint sample does not reach is written absent, naming the instruments
  without a return there, where it had said nothing to do.

**`galata-markets`** (new, not published)

- **The one door for market data** (`add-galata-markets`): history from the
  tape as Arrow IPC (`/v1/tape/{kind}`), candles at a period (`/v1/candles`),
  venues and instruments in one format (`/v1/venues`, `/v1/instruments`), and
  the live window as server-sent events (`/v1/live`), resumable by
  `Last-Event-ID`, joinable to a history read by its tape bound, with every
  hole the bus declared filled in place from the record. A token per client;
  it reads the tape and the archive read-only, reads the bus as `markets`,
  publishes nothing, and links no venue transport.

**`galata-broker`**

- **galata-markets' identity** (`add-galata-markets`): `grants::table` grants
  `markets` the stream info of MARKETS and STATUS and consumers of its own on
  them, replies on `_INBOX_MARKETS` alone, and nothing else — no publish, no
  stream administration, no account data. `GALATA_MARKETS`,
  `GALATA_MARKETS_INBOX`, `streams::MARKET_STREAM` and `streams::STATUS_STREAM`.
- **The broker keeps a window of the bus** (`add-bus-replay-window`):
  `streams::table` declares MARKETS (`markets.>`, two hours within a byte cap),
  ACCOUNTS (`accounts.>`, seven days) and STATUS (`status.>`, the last message
  per subject); `streams::apply` creates or updates them, reporting each one;
  `streams::connect_admin` and `streams::held` connect as the new `bus-admin`
  login and read what a stream holds. `bus-admin` may create, update and read
  the declared streams, on an inbox prefix of its own, and nothing else; no
  other login gains any stream right.
- `Subject::account` and `Subject::of` for an account envelope:
  `accounts.<venue>.<alias>.<kind>`, refusing an alias shaped like an address.
  `accounts.` joins `ROOTS` with the first login granted it, in the ledger's
  change.

**`galata-wire`**

- **A subaccount's margin, positions and collateral, as stated**
  (`add-derive-account-ledger`), additive: `Event::MarginState`,
  `PositionState` (options and perpetuals, with the venue's greeks) and
  `Collateral`, with `Kind::MarginState`, `PositionState` and `Collateral`
  addressed by account and `Series::MarginState` for the read a gap is about.
  Every figure optional.
- **An account's spot and borrowing, as stated**
  (`add-hyperliquid-portfolio-margin-state`), additive: `Event::Balance`,
  `BorrowLend`, `LendHealth`, `PortfolioMargin` and `TokenMargin`, with
  `Kind::Balances`, `BorrowLend`, `LendHealth`, `PortfolioMargin` and
  `TokenMargin` addressed by account, and `Series::Balances` and `BorrowLend`
  for the reads a gap can be about. Every figure a `Num` as the venue printed
  it, absent where it stated none; the portfolio-margin ratio is the venue's,
  never computed.
- `GapCause::Unpublished` (`unpublished`), additive (`add-bus-replay-window`):
  the bus did not carry a span the record holds, so a consumer fetches it from
  history. Sent on the bus only and never archived, so the tape never holds
  one. Every other cause says the data exists nowhere.
- `Kind::OptionPricing` (`option_pricing`) and `Event::OptionPricing`: an
  option's implied volatility, bid and ask volatility, delta, gamma, vega,
  theta, rho, forward and discount factor, each as the venue printed it. Not
  separately declarable: it rides an option's ticker.
- `Instrument::strike`, `Instrument::expiry_micros` and `Instrument::right`,
  for an option. Each is defaulted on deserialisation, so an envelope written
  before them still reads. **Breaking** for a struct literal.
- **BREAKING: one reference format for every venue**
  (`normalise-instrument-reference`). `Instrument` gains `venue_symbol`, `dex`,
  `price_figures`, `min_notional`, `max_leverage` and `isolated_only`, so a
  venue whose prices have no fixed tick, or whose minimum is a value, is
  stated without loss; `Instrument::price_is_valid` applies the rule. Each is
  defaulted on deserialisation, so a row written before them still reads. An
  out-of-tree venue building an `Instrument` by struct literal adds the six as
  `None`, which states nothing it did not state before.
- `Fill::liquidated` (`move-watcher-onto-markets`, design D9): whether the
  fill liquidated the account, where the venue says; `None` where it does not
  (Derive) or could not be told. Defaulted on deserialisation, so an envelope
  published before it still reads. **Breaking** for a struct literal. The
  projection's `fills` gain the `liquidated` column, null where unsaid.

**`galata-datawatch`**

- **A Derive session key, made and signed with** (`add-derive-account-ledger`,
  behind `derive-xyz`): `adapters::derive_xyz::sign` signs a request's time
  with EIP-191 and says a key's address; `galata-session-key` makes a key and
  writes its private half to a pipe only, which
  `scripts/make-derive-session-key.sh` hands to `gv set`, printing only the
  address. `k256` and `sha3` come with `derive-xyz` and nothing else.
- **A ledger account names its session key's variable** where the venue signs
  its reads, and no dexes where it reads a wallet whole
  (`session_key_var`, `session_key_warn_days`); `LedgerCost` says which
  (`has_dexes`, `reads_with_key`). A secret written where its variable
  belongs is refused without being repeated.
- **The ledger reads an account's spot and borrowing**
  (`add-hyperliquid-portfolio-margin-state`): each snapshot asks every polled
  Hyperliquid account's `spotClearinghouseState` and `borrowLendUserState`
  once, whatever its mode, each archived with the token names `spotMeta` gave
  at discovery, each on its own cadence and a miss a gap in its own series.
  Under portfolio margin the venue's own ratio and per-token figures are
  recorded as stated. Their weight is declared and checked against
  `ledger_share` at load. `ledger::project` projects the five new kinds, and
  `ledger::project::newest` returns an account's latest rows of a kind with
  the time they were read.
- **Candles at a period** (`add-galata-markets`): `tape::bars` builds bars at
  1m to 1d from the `candles` dataset exactly, from the finest held interval
  that divides the period and covers the bar with final bars, never mixing
  intervals; each bar states its source interval, how complete it is, whether
  a recorded gap touches it and whether it is final; a span no source covers
  is named, not filled. `Forming` keeps the live bar with the same function.
- `ingest::normalise_replayed`: a payload read back out of the record,
  normalised and emitted with no archive handle, for a reader whose view of
  the record is read-only. `ingest_replayed` is now that, and touches its
  archive parameter no more than it did.
- **Hyperliquid records reference data** (`normalise-instrument-reference`):
  each captured dex's `meta`, at capture's start and every five minutes,
  becomes a row per captured coin in the one format — the grid and five
  significant figures, the lot and a minimum value of 10, the leverage, the
  venue symbol and dex. The universe check now keeps the answers it was
  decided on, through the one path. A coin the venue has delisted is recorded
  inactive and leaves the set. `hyperliquid::meta_page` and
  `hyperliquid::listed`; `Client::meta` replaces `Client::universe`.
- Derive's reference rows state the venue symbol; rh-chain's, the contract.
- The tape's `instruments` dataset gains the six columns, appended and
  nullable; segments written before still read.
- **Capture declares what the bus did not carry** (`add-bus-replay-window`).
  An event dropped from the bus — the queue to the broker full, or a publish
  refused — is noted by its receipt time; capture sends for every pair it
  covers a gap with the cause `unpublished` over the dropped span, on the bus
  only, just before the first event received after the span (or once a
  publish succeeds with the queue empty), so it is stored where the hole is.
  The record is unaffected and holds no declaration. A declaration that cannot
  be sent stays pending, merged with the next span. `NatsSink::unpublished`
  hands the pending span to the publish task; `Unpublished::ends_before` says
  whether an event is the first after it.
- `galata-bus`, the broker's process (`add-bus-replay-window`): it starts a
  helper of itself that waits for the server, applies the stream table as
  `bus-admin` and logs what each stream holds, then becomes `nats-server`
  (`exec`), so launchd's stop reaches the server directly. A table it cannot
  apply is logged by name, and the server serves on without it.
- The `derive-xyz` venue, behind a feature of that name and off by default:
  options on Derive (derive.xyz), from public data. One ticker payload becomes
  a `quotes` row, a `marks` row and an `option_pricing` row; the index of each
  underlying in the set is captured beside its options. No credential, no
  order method, and no public trades.
- The **perpetual of each underlying** in a `derive-xyz` option set, captured
  beside its options and declared by nobody: its top of book in `quotes`, its
  mark in `marks` and its funding rate in `funding`. Not counted toward the
  cap. One the venue does not list is retired before the first subscribe and
  the options start without it. No book depth.
- An instrument can **leave a running set**. When a venue's reference data
  says an instrument is inactive, or the loop's clock passes its stated
  expiry, its subscriptions stop being declared, a reconnect does not ask for
  them, a lost connection records no gap for them, and the status snapshot
  lists it under `left` with its reason and time. The mechanism reads the
  vocabulary and names no venue. `Capture::retire`, `Capture::retire_step`,
  `Held::retire`, `Retirement`, `Coverage::forget`.
- A reference refresh on the stream path: `Capture::refresh_reference_with`
  and `Capture::reference_step`, with `adapters::ReferenceSource`.
- `Adapter::implied_subscriptions`: subscriptions that follow from the
  declared set and are declared by nobody.
- `Declaration::max_instruments`, and `Adapters::max_instruments` and
  `Adapters::instrument_problem`: a venue may state a cap on its declared set
  and a form its names take, and a configuration over the cap, or naming an
  instrument twice, or naming one the venue's names cannot be, is refused when
  it is loaded (`ConfigError::Instruments`). **Breaking** for a `Declaration`
  struct literal.
- The tape projects `option_pricing`, and the `instruments` dataset gains
  `strike`, `expiry_micros` and `right`, appended and nullable.
- `Status::left`, absent from the snapshot while it is empty.

### Changed

**`galata-markets`: `/v1/accounts` and `/v1/pnl/rolling` answer faster,
the same answers.** The listing took each kind's newest receipt by reading
every row of every kind of every account; it now reads a state kind's newest
off its segments' names and a whole file's off its `recv_micros` column alone
(`ledger::project::newest_receipt`, which the ledger's start `mark` uses too),
and asks the account stream's subjects for their newest messages sixteen at a
time instead of one after another, through one stream handle. Rolling PnL
computes its accounts together, reads every close at a window's start it
needs at most eight at a time before computing, and the books' prices look
up each instrument's mark and delta, and each factor's mark, at once.
`galata-segments` gains `max_i64`, an exact maximum of one Int64 column that
decodes that column alone.

**`galata-markets`: the tape reduced to the newest row of each span**
(`serve-tape-newest-each`). `/v1/tape/{kind}` takes `every=<microseconds>`
and answers, for each ticker and each span of that length, the newest row in
it, unchanged, in either form. A row is placed by its venue time, or by when
it was received where the venue stated none. The row limit counts what is
answered. Funding is every update the venue sends, about 160,000 rows a
market a day, so a chart asks with `every=3600000000`: 30 days is 720 rows.

**`galata-exec`: a spent venue budget refuses, it does not hold the loop**
(`bound-exec-venue-waits`). Once it takes orders, a request that would wait
more than 2 s for `exec_share` fails with "the venue budget is spent", and
three tenths of the share is kept for cancels, the cancel deadline and the
read of open orders a cancel-all or a halt needs. The report gains
`budget_refused` and, per account, `open_dexes`. galata-exec's loop and its
commands share one budget, where each had the whole share. The guard's share
follows what it guards (one look over every account and dex a minute, half
as much again) in place of a fixed 0.02; it reads first the dexes
galata-exec reported orders on, and cancels what it could read on an algo
account where another dex could not be read. The API wallet's daily check, whose
first ask comes at start when the budget is often spent, is asked again five
minutes after the venue did not answer, until it does; it used to wait a day.

**`galata-exec`: nothing from before a start is sent**
(`skip-commands-before-start`). On an algo account on Hyperliquid, a command
galata-markets received before galata-exec's start began is not executed: a
cancel is answered as already done without asking the venue, since the start
cancel removed every order, and a placement or an amendment is refused
unsigned, saying so. A shared account's are executed as before.

**`galata-exec`: a held loop no longer ends it** (`keep-exec-up`). A missed
heartbeat on the order reader after a turn of the loop that took 20 s or more
(a venue request waiting on `exec_share`, most of all) is put down to the loop
and the reader goes on; three missed within 150 s with the loop free end
galata-exec as one did before. A strategy's cancel-all received before its
last one began, with nothing placed or amended since, is answered as already
done without reading the open orders. galata-exec and its guard log at `info`
when `RUST_LOG` is unset, not errors alone.

**`galata-exec`: a command that waited adds no order, and is sent at most
once** (`drop-stale-exec-commands`). A placement or an amendment taken more
than 30 s after galata-markets received it is refused unsigned, with the wait
as its reason on the strategy's refusals; a cancel is sent however old. A
command is now acknowledged to the order stream as it is taken, not after the
venue answers, so a long queue is no longer handed over again while it is
worked, and a command taken as galata-exec stops is not sent at its next
start. On both venues.

**galata-markets allocates with jemalloc on Linux** (`crates/galata-markets`,
`adopt-markets-jemalloc`). Under bursts of large account history answers,
glibc kept about 1 GB resident between them, even with `MALLOC_ARENA_MAX=2`.
jemalloc with background purging and a one-second decay returned to about 40 MB
(`measure-markets-allocator`).
- `tikv-jemallocator` is the global allocator of the `galata-markets` binary
  alone, on Linux alone. It is pinned to 0.6.1 (jemalloc 5.3.0): 0.8.0
  (jemalloc 5.4.0) peaked about 450 MB higher inside each burst. galata-risk, galata-paper, galata-exec and
  galata-exec-guard, built into the same image, are unchanged, and so is a
  macOS build.
- Its settings, `background_thread:true,dirty_decay_ms:1000,muzzy_decay_ms:0`,
  are compiled in from the workspace's new `.cargo/config.toml`
  (`JEMALLOC_SYS_WITH_MALLOC_CONF`). `_RJEM_MALLOC_CONF` overrides them at
  runtime; nothing sets it.
- At start it logs one `allocator` line: jemalloc's version, whether
  background purging is on as jemalloc reports it, and the configuration
  compiled in (`galata_markets::allocator`). A test fails when the
  configuration did not reach the build.
- `deploy/container/Containerfile.markets` copies `.cargo/` into its build
  stage, and refuses the image unless the new binary's start-up line reads
  `background_thread true`.
- The launcher keeps `MALLOC_ARENA_MAX=2` on its line, so a rollback to an
  earlier image needs no other change.

**BREAKING (retention): the bus's account and risk streams keep seven days or
a byte cap, whichever is less** (`galata_broker::streams`, `cap-bus-streams`).
On 2026-12-05 `ACCOUNTS`, with no cap of its own, held 3.02 GB of the
broker's 4 GiB file store, about twelve times its projected week, and the
broker was killed twice at its 1G memory limit.
- `ACCOUNTS_BYTES` (1.5 GiB, about 3.5 days at the week's rate) and
  `RISK_BYTES` (256 MiB) cap the two streams; `MARKET_WINDOW_BYTES` falls
  from 2 GiB to 1 GiB, more than twice the window today's instruments fill. The oldest message is removed at either limit; a new
  one is always stored and acknowledged.
- `FILE_STORE_BYTES`, `UNCAPPED_ALLOWANCE` and `budgeted`: the caps and a
  named allowance for each small uncapped stream must leave a quarter of the
  store free, and the figure must match `config/nats-server.conf`.
- galata-markets refuses `/v1/accounts/live?from=` before the oldest message
  the stream holds (`410`, `Refused::AgedFrom`), as it refused a position;
  a history read is unchanged, since it starts from the projection.
- The broker trims ACCOUNTS to its cap at its first start with the new table.
- **galata-paper sends a state set only when it changed**: one paper account
  in positions was 55% of the stream's messages, its unchanged open orders and
  balances sent with every revaluation. The last sets sent are kept in the
  engine's checkpoint (`Snapshot`, `Engine::skip_unchanged_sets`); a
  checkpoint from before restores with the skip off until the next one.

**A merged segment states what its inputs stated, and a ledger's start
restores the account a merge dropped** (`galata-segments`, `galata-datawatch`,
`keep-segment-labels-through-compaction`)

- Compaction wrote its merged segment without the footer labels its inputs
  stated. The ledger's record states whose rows a segment holds there
  (`galata.account`, `galata.account_fp`) and had been compacted hourly since
  2026-11-28, so every closed hour and day of it read back as nobody's: a
  transfer between the owner's accounts was read at a start with the wrong
  side or none, the first fold report after a restart had the wrong cash
  until the venue stated the transfers again, and the ledger-update
  projection held them twice.
- `compact_partition`, `compact_closed` and `compact_closed_hours` state the
  inputs' labels in the segment they write, compared whole. Segments stating
  nothing merge into the segment they always did, byte for byte.
- A set whose inputs state different labels is left unmerged, every segment
  and row in place, and named in `Compacted::left` (new; **breaking** for a
  `Compacted` struct literal). The run goes on. `galata-compact` and the
  ledger log each partition left.
- `galata_segments::relabel` rewrites one segment under its own name so that
  it states the labels given, a bounded piece at a time, its rows, their
  order and the columns its footer states bounds for unchanged. `labels`,
  `Segment::labels` and `Segment::pruned_columns` read what a footer states.
  `SegmentError::NotASegment`.
- A ledger's start walks every segment of its venue's accounts before it
  reads its record (`ledger::check_and_restore`, with `walk`,
  `check_fingerprints`, `restore`, `Stated` and `Restored`).
  - The alias check covers every segment that states a fingerprint, where it
    read the newest alone. `check_fingerprints` takes the venue and returns
    the walk.
  - A segment stating no account is restored from its directory's other
    segments where they agree on one.
  - A directory with nothing to restore from is left, and named in a warning.
- `LedgerStatus::unlabelled_segments` states the segments a start left
  stating no account, zero included.
  `LedgerRun::with_unlabelled_segments`; `LedgerParts::unlabelled_segments`
  (**breaking** for a `LedgerParts` struct literal).
- `LedgerError::Unlabelled` now means that no segment of an account states a
  fingerprint, where it meant the newest did not.

**A record is read a bounded piece at a time, and an order history is
archived once** (`galata-segments`, `galata-datawatch`, `galata-backup`,
`bound-ledger-record-read`)

- `galata_segments::stream_segment` and `stream_segment_range` (`Pieces`,
  `Segment::pieces`, `BATCH_BYTES`) read a segment in pieces of at most 8 MiB
  decoded, the same rows in the same order as `read_segment` and
  `read_segment_range`, which stay for files small by construction. A piece
  is planned from the footer, along the pages of the widest column, so a
  segment written as one large row group is read within the same bound.
  `Segment` gains `open_paged`, `groups_for_range`, `int64_min`, `read_group`,
  `row_groups`, `rows_in`, `schema` and `path`.
- `SegmentWriter::write` closes a row group at `ROW_GROUP_BYTES` (32 MiB
  **decoded**, counted by the writer) as well as at `MAX_ROW_GROUP_ROWS`. A
  dataset whose groups are under that at 16,384 rows is written as before.
- `replay::stream_range` holds a piece of each segment overlapping the
  moment being replayed, where it held each of those segments whole. Rows a
  segment holds out of receipt order still come out in order, exactly:
  `Replay` holds a row until the row group's own keys and the later groups'
  stated least receipt rule out anything earlier. `Replay::most_held_bytes`
  and `HELD_LOG_BYTES` say what it held. A ledger's start no longer needs the
  memory of its record's largest file.
- Compaction and the restore test's read of the ledger record read the same
  way. What a compacted segment holds, and in what order, is unchanged.
- **The ledger archives of a Hyperliquid order history only the orders the
  last archived answer did not state**, byte for byte; the first answer of a
  run whole, and `[]` where an answer adds nothing
  (`AccountVenue::repeated_elements`, `ledger::run::list_of`). What is read
  back, published and projected is unchanged. An answer in the record after
  the first of a run is no longer the venue's whole window.
- A streamed fill or order change asks for the order history alone
  (`AccountVenue::history_asks_on_change`); the PnL history is read at the
  events cadence only.
- A build without this change reads the new segments and the shorter answers
  as it reads today's.
- `config/containers.conf.example` states 1G for the Hyperliquid ledger,
  from its container's measured peak (456 MiB over a start and an hourly
  compaction, 2026-12-05); it stated 512M.

**A warm bound no longer looks at every segment again**
(`galata_datawatch::tape::LabelCache`, `speed-up-market-reads`). A
partition's per-venue frontiers are kept against the listing they were read
from and reused while the listing cache hands back the same listing, instead of
`stat`ing every segment to guard its label. Over 27,519 candle segments the
warm bound galata-markets computes on each candle request fell from 75 ms to
7.5 ms, and a day of one ticker's candles from 95 ms to 26 ms, on the host's
disk. `LabelCache::label_lookups` counts the labels asked for.

**The closed days are projected once a night, not every hour**
(`py/flows/project.py`, `project-closed-days-nightly`). `project-the-recent-days`
still runs hourly at :40, but now rebuilds today so far; only the 00:40 run,
behind the 00:20 compaction, rebuilds the three closed days as well. At a
day's 32.7 million payloads the four-day window took 186 s of the lane's four
CPUs and the record's one hold every hour, for days that do not change. A
missed or failed 00:40 run now leaves yesterday's last minutes off the tape
until the next night's run, rather than the next hour's.

**A paper account is not reset under an enabled algo** (`galata-markets`, `add-controlroom-algos`)

- `POST /v1/paper/accounts/{alias}/reset` answers 409, naming the algo, while
  an algo whose record names the account is enabled: disable it first. An
  account no algo names, or whose algo is disabled, resets as before.

**An algo's instrument terms are read again until read** (`retry-algo-terms`).
The runner read each declared instrument's terms once, one after another,
before handing anything to the algo; an instrument whose read failed or timed
out had none until capture next published them, which can be hours. It now
reads them in the background, one at a time with 60 s each, and reads a
failed one again after 15 s, doubling to 5 minutes, until galata-markets
answers. A slow answer no longer delays the start. Terms come from the venue's
instrument list, `/v1/instruments?venue=`, which answers in milliseconds, not
the one instrument's route, which also works out what the tape holds and could
take tens of seconds.

- **One engine serves every flow module of the lane**
  (`adopt-project-scoped-engines-datawatch`). `py/cereyan.toml` sets
  `engine_scope = "project"`, as the watcher lane does, and `warm_engines`
  falls from 8 to 5: the 4 processors, no runs that hold none, and one spare.
  Warm engines now follow how many runs execute at once, not how many flow
  modules there are, so adding a module needs no change to the pool.
  `py/tests/pool.py` holds the scope, that no flow is isolated, and the count.
- **The lane runs on cereyan 3.6.0** (`upgrade-galata-lanes-cereyan-3-6`).
  The pin moves to `>=3.6.0,<4`. Up to 3.5.0, a cancelled, timed-out or
  killed engine was signalled alone, and a binary its run had spawned kept
  running: a `galata-tape-rebuild` or `galata-compact` could outlive its
  engine and its hold on `galata-record` while the next writer started. 3.6.0
  stops the engine's whole process group. No flow needs a binary to outlive
  its engine. The pool and the run store are unchanged.
- **The lane runs on cereyan 3.5.0** (`upgrade-datawatch-cereyan-3-5`), the
  release the watcher lane runs. The pin moves to `>=3.5.0,<4`. 3.4.3 stops a run being handed to two engines and
  left with neither, which stalled a one-at-a-time flow's schedule for good.
  3.5.0 applies `max_engines` as given, even above the CPU count, so
  `py/tests/pool.py` now holds the 4-processor ceiling for the lane's own
  reason: every run spawns a binary that works on the container's CPUs, read
  from the `flows` line of `config/containers.conf.example` rather than kept
  as a literal 4. Engines still serve one module each, and the run store is
  unchanged.
- **The lane runs on cereyan 3.4.3** (`upgrade-datawatch-cereyan-3-4`). The
  pin moves from `>=2.3.1,<3` to `>=3.4.3,<4`. 2.3.1 never reaped the engines
  it told to exit, so each stayed a zombie child of `cereyan serve` and the
  count grew without limit. With it:
  - `py/cereyan.toml` sets `[server] max_engines = 4` and `warm_engines = 8`.
    Since 3.0 a server starts with one processor, and a history rebuild
    waiting out a retry holds its processor, so one processor would leave the
    record's judge waiting behind it for up to about 12.5 minutes. The writers
    still run one at a time, because `galata-record` has one unit.
    `py/tests/pool.py` holds both numbers.
  - Every scheduled flow declares a `start_deadline`: 30 minutes for the
    hourly flows, 15 for the half-hourly ones and an hour for the daily and
    weekly ones. A run that cannot start in time (no engine, or the record
    held) is skipped rather than queued, and the next slot is its retry.
    `py/tests/deadlines.py` holds that each deadline is shorter than its
    schedule's period.
  - **The run store starts empty.** The flows image's `CEREYAN_HOME` moves to
    `/data/cereyan-3`. The 2.x store at `/data/cereyan` is left unread, so
    the previous image can still be started with its history. Remove it once
    3.4 has run for a week.
  - Nothing the flows rely on moved. The lane's tests passed on 3.4.3
    unchanged; the retry test now also covers the covariance, signals and
    reference tasks.
- **Paper reads and writes are granted apart** (`add-strategy-risk`):
  `controlboard`, `operator` and `risk` read paper accounts; only
  `controlboard` and `operator` write. galata-risk now sees paper accounts in
  `/v1/accounts`, marked paper.
- galata-book, galata-risk and galata-markets move to galata-quant `v0.5.0`.
- **Breaking: no instrument cap of galata's own** (`dynamic-watchlist-on-bus`).
  `Adapters::max_instruments` is now `Adapters::subscription_limit`, the
  venue's own limit in subscriptions (Hyperliquid's 1000 per address, half
  kept for a handover), checked against instruments times series; Derive's
  50-option cap and `derive_xyz::MAX_INSTRUMENTS` are gone. A Derive start
  where every declared option has expired now runs with nothing subscribed
  rather than refusing. `Adapter` gains `listing`, `listing_of_pages`,
  `subscription_limit` and `subscriptions_per_instrument`, all defaulted;
  `Sink` gains `emit_listing`, defaulted; `Outbound` gains `Listing`.
- galata-markets' bus identity may now write the watchlist bucket, and
  nothing else. One `/v1/prices` or `/v1/live` question names up to 500
  tickers, a bound on the request rather than on what is captured.

- **The deployment's configuration document is composed, not kept by hand**
  (`compose-deployment-config`). `var/datawatch.local.toml` is now generated at
  every service start (`run-service.sh`'s `use_config`) and by
  `scripts/compose-config.sh`: the committed `config/datawatch.toml` followed by
  this machine's `var/datawatch.overlay.toml` (`[broker]`, `[ledger]`), under a
  header carrying the body's digest. A table in both, a hand edit to the
  generated document, and a hand-kept one are refused by name, never
  overwritten; `--migrate` turns a hand-kept document into an overlay once,
  only if the composition reads exactly as it did. `required-secrets.sh` and
  `mint-service-tokens.sh` read the composed document. On 2026-11-28 four
  committed instruments did not reach capture until copied by hand.

- A reference refresh that fails is logged once for a run of failures, and
  once when it reads again, rather than at every refresh.
- **Breaking:** `VenueConfig::candle` is `Option<String>`. A venue that pushes
  no bars states none; Hyperliquid still requires it and refuses its absence
  by name.
- `adapters::check_universe` takes the caller's clock reading and returns the
  reference answers it read, which the boot takes through the one path.
- A stream venue that serves no history boots without a walk.
- **BREAKING: a venue declares how soon it answers a keepalive**
  (`capture-recovers-dead-connections`). Both `ConnectionPolicy` variants gain
  `reply_secs: Option<u64>`, read through `ConnectionPolicy::reply_secs`. An
  out-of-tree venue adds `reply_secs: None` to keep today's behaviour, in which
  nothing is inferred from a connection's silence. Hyperliquid declares 10 s.
- **BREAKING: a ledger venue answers account-wide reads**
  (`add-hyperliquid-portfolio-margin-state`). `ledger::run::AccountVenue`
  gains `account_wide_asks`, `account_wide`, `reference` and `compose_wide`;
  an out-of-tree venue with none returns `&[]` from the first and is never
  asked the others. `config::LedgerCost` gains `balances`, `borrow_lend` and
  `reference`, which a struct literal must name.
- **BREAKING:** `config::LedgerCost` gains `has_dexes` and `reads_with_key`,
  and `config::LedgerAccount` gains `session_key_var` and
  `session_key_warn_days`, which a struct literal must name; `dexes` may be
  absent (`add-derive-account-ledger`).
- `AccountMode::equity_not_held` says a unified or portfolio-margin account's
  collateral is "recorded as balances", where it said "out of scope".

### Removed

- **Off-site backup is retired** (`retire-offsite-backup`). **Breaking for
  operations**: nothing copies this machine's record off it any more. The
  `galata-backup` crate is gone with its three binaries (`galata-backup`,
  `galata-backup-run`, `galata-restore-test`), and so are the `backup` and
  `backup-job` images, `deploy/nas/`, `var/backup.toml` and the
  `GALATA_BACKUP_*` secrets. `galata_broker` no longer has the `backup`
  identity (`GALATA_BACKUP`, `GALATA_BACKUP_INBOX`) or the `backup` consumers
  (`BACKUP_CONSUMER`, `BACKED_UP`, `backup_consumer`, `apply_consumers`), and
  the generated authorization file no longer names `backup` or
  `GALATA_BROKER_PASSWORD_BACKUP`. `galata_datawatch::health` loses
  `Reports::backups`, `backup_copy` and `restore_test`, `CopyLag` and their
  findings. `install-services.sh` refuses to install a `backup:*` service
  and still removes one with `--uninstall`. `var/state` and galata-markets'
  rebuild from it are unchanged. See [The state folder](docs/state-folder.md).
- **No Python signals calculator and no research library in production**
  (`retire-galata-research-from-production`). Every signal is computed and
  committed by `galata-quant-signals`, so `derive-the-signals` loses its
  `PYTHON` branch, its hand-off under `var/signals-staging` and its
  `galata-signals-commit` step, and the lane's runner no longer knows
  `galata-signals`. The flows image no longer builds `py/signals`'
  environment, installs galata-research or carries `galata-signals-commit`,
  and `scripts/build-images.sh` no longer fetches or bundles galata-research
  (`RESEARCH_URL`, `RESEARCH_COMMIT`, `GALATA_RESEARCH` and `build/` are
  gone): building the image needs no checkout or credential of a private
  repository. `py/signals` stays as a development oracle, run from a
  developer's environment by `galata-signals-compare` and
  `scripts/compare-signal-span.sh`. `scripts/check-no-research-in-lane.sh`
  fails if a flow names the Python calculator or the image definition names
  galata-research or `py/signals`' environment. A machine that built the
  image before may delete `var/cache/galata-research.git`.
- **The `jump_risk` signal is retired, and the lane no longer fetches
  history** (`consolidate-market-data-fetch`). The algo that was the signal's
  only reader no longer reads it: `galata-signals jump_risk`, `[jump_risk.1h]` and
  its run in `derive-the-signals` are gone. The flow `update-the-reference`
  and the `backup:reference` job are removed, with the reference store's mount
  in the flows container and `GALATA_REFERENCE`; `galata-backup-run` knows no
  `reference`. No scheduled process reads or writes a reference store, and
  `../galata-research/var/reference` is no longer read. Historical data is
  fetched by hand with `galata-history`, into `~/marketdata`.
  **After deploying, uninstall the old job**:
  `scripts/install-services.sh --uninstall backup:reference`, and remove its
  report, `backup-reference.json`, from the status folder, or health goes on
  judging it. A `reference` line in `var/backup.toml` is read by nothing.
- **BREAKING: galata-tower is retired** (`retire-galata-tower`). The operator
  UI is no longer a service of the deployment: `install-services.sh` and
  `run-service.sh` know no `tower`, and `vet-config.sh`,
  `required-secrets.sh` and `mint-service-tokens.sh` no longer serve it.
  `scripts/lib/broker_addr.py`, which pointed it at the broker, is gone. Every
  service now runs in a container of its own.
- **BREAKING (`galata-broker`): the `reader` identity is removed.**
  `grants::table` no longer grants `reader` `status.>`, and
  `config/nats-authorization.conf` no longer declares it or reads
  `GALATA_BROKER_PASSWORD_READER`. Its only user was the tower; status is read
  through galata-markets' STATUS consumer.

### Fixed

**Paper trading resumes both readers after a broker restart** (GAL-182).
The service reopens the market and order streams from their next unapplied
sequences. It pauses commands while the market reader catches up. An idle
market can resume without waiting for a new quote.

**A venue slow to answer a routine read no longer makes the exec guard
cancel** (`galata-exec`, `bound-exec-routine-reads`). On both venues each
read galata-exec makes on its own timer has 4 s and a round of them 8 s, and
a round stops at its first failed or abandoned read. The next round starts
with what it did not reach, and each round ends with a heartbeat. Commands
keep their limits. The exec report gains `routine_reads_abandoned` and
`last_routine_read_abandoned_ms`.

**An exec guard no longer cancels on one failed read of galata-exec's
report** (`galata-exec`, `guard-keeps-last-heartbeat`). The report is
replaced by a rename every 5 s, and from the guard's container the file can be
missing for about 200 ms. The guard took such a read for a stale heartbeat and
cancelled every algo order, though galata-exec was healthy and the declared
limit is 20 s. It now judges the last heartbeat it read, which still goes
stale on its own if galata-exec stops. Both guards' reports gain
`heartbeat_reads_failed`, the count of such reads since the guard started.

**A paper account holds margin for one side of an instrument's resting
orders** (`galata-paper`). A resting bid and a resting ask in one instrument
were each held as if both would fill, though once one fills the other only
reduces what it made. A grid that rests a bid and an ask in each of its
instruments was refused for `insufficient_margin` on a paper account the same
grid fits on the venue, and the algo tried again every few seconds. Per
instrument, the margin held is now the larger of what its bids and what its
asks would add; orders on one side still add up, and a new order is counted
on its side the same way.

**A staged segment that does not read no longer holds every promotion back**
(`galata-datawatch`, GAL-38). A capture segment torn by a reboot of the host
ended every merge of its staging partition, so the capture's promotions to
the archive failed every interval and nothing it recorded reached the archive
until someone looked: on 2026-12-13 a venue's quotes stayed staged for four
hours. A segment that does not read is now renamed with `.unreadable` beside
where it was, logged as an error, and counted in the status file's
`staging.set_aside`; the rest is promoted. One partition's failure no longer
stops the partitions after it being promoted either.

**A copy set aside in the ledger tree no longer takes the book's risk down**
(`galata-markets`, GAL-53). `GET /v1/accounts` listed every `venue=` folder
of the ledger tree as a venue, a copy kept beside a venue's ledger
(`venue=hyperliquid.prod-copy-1`) among them; asking that "venue's" accounts
was refused, and galata-risk, which reads every account listed, failed the
whole book. A venue, account or kind folder whose value is not a name
(letters, digits, `-` and `_`) is now left out of the listing, and said once
in galata-markets' log.

**An exec guard that cancelled keeps saying so through a gap, and a slow
check no longer reads as a stopped guard** (GAL-46, GAL-52).
- galata-markets' health used to drop a guard's standing `cancelled` finding
  while the guard was not reporting, so the finding came back as new after
  every gap, and the watcher announced one old cancellation again and again.
  The last report's findings now stand through a gap, under the same
  identity; a guard that has written no report is only not reporting.
- The Hyperliquid guard gives one check at most 45 seconds. A round the venue
  holds up is left, said as the guard's last failure, and its report written,
  so health never reads a working guard as stopped. A slow round is how the
  guard looked frozen after a broker restart on 2026-12-11, when its share of
  the venue budget was a fiftieth and a stale heartbeat made it read every
  account on every dex.

**The admitted listener's check asks who a container is, not only whether it
connects** (`scripts/admitted-listener-check.sh`). On a host running Homebrew's
`tailscaled`, a container reaches Tailscale Serve by the tailnet name, and the
check failed there as if the container would be served as the owner. Measured
on 2026-12-13, Serve passes such a request on with the container's own address
and no login, and the listener refuses it (`no_login`). The check now sends a
container that connects through Serve to `/v1/health`, with the image's own
`openssl s_client`. It passes only when the listener refuses the container for
who it is ("no login was stated" or "this login is not admitted"). An answer
that admits it, or one that cannot be read, fails as before. On a host whose
containers cannot connect through Serve, nothing changes.

**A report missing for a moment refuses no order and makes no finding**
(`galata-markets`, `keep-last-status-read`)

- A service replaces its report in the status folder by renaming a new file
  over it. Read from another container, the name is missing for about 200 ms
  at each replacement. An order checked at that instant was refused as "the
  strategy window is not rebuilt since galata-exec started", and health asked
  at that instant could read a running service as not reporting.
- galata-markets now keeps the last copy of each status document it read, and
  uses it for 10 seconds where the file is missing or not valid. The file is
  still read every time, and the copy is judged by the heartbeat inside it, so
  a stopped service is seen no later.
- `galata_markets::Markets` gains the public field `status_files`.

**An algo's own fill is no longer kept from it when the venue is silent**
(`galata-exec`, `galata-datawatch`, `reattribute-unanswered-algo-fills`)

- galata-exec keeps the venue's order id from its answer to every placement,
  an algo's as it did a client's. A fill of an order it placed is attributed
  with no venue read, whether or not the order ever rested.
- A fill of an order it does not know, where the venue's `orderStatus` fails,
  times out (2 s) or does not know the order yet, is **undetermined**: held
  with the hand's position and asked for again (2 s, doubling to 30 s, four
  orders at a tick; no algo's after 10 minutes). Before this the one failed
  read was taken as "a hand order" for good: on 2026-12-08 an algo's order
  that filled at once was booked as no algo's, the algo placed it again, and
  the account held twice what the algo knew.
- When an order is learnt to be an algo's, its fills held as undetermined or
  as no algo's move to that strategy and are published to it, once. No order
  is sent. An algo can therefore be handed a fill after its order has ended
  for it.
- galata-exec's report gains `undetermined` (coin and time) per account, left
  out while empty. Health lists
  `exec:<venue>/undetermined-fill/<alias>/<coin>` as a warning once one has
  stood a minute.
- `galata_exec::config::HEARTBEAT_STALE_SECS` names the guard's default.

- **An account history makes JSON of its window's rows only**
  (`galata-markets`, `accounts::join`). A history reads every projection
  segment from its window's start, and every row read was made JSON before the
  window was applied: two hours of a snapshot kind a day ago made JSON of a day
  of snapshots, 113,858 rows, to answer none (477 MB, now 81 MB, measured on a
  copy). The bound is still the whole projection's newest receipt, the answer
  is unchanged, and a window over the row limit is refused on the projection's
  count before a row is made.

- **galata-markets keeps the newest eight gap fills** (`fill::FILLS_HELD`).
  Every span declared since the start was held for good, each up to
  `FILL_CAP` events; a fill dropped is made again if it is asked for again.

- **galata-markets no longer creeps to its memory limit between answers**
  (`scripts/run-service.sh`). Its container now runs with
  `MALLOC_ARENA_MAX=2`. With glibc's default of eight arenas per CPU, each
  large answer built on a blocking thread left its arena resident at that
  answer's peak: on 2026-12-07 fourteen arenas of 64 MiB held the container at
  1.4 GiB between answers, one account history then took it past 2G, and it
  was killed after a 24-minute hang. The example's `markets` limit is 3G until
  an account history of a snapshot kind is bounded.

- **An algo runner's market and account windows outlive a restart of the
  broker** (`galata-algo`, `runner-windows-recover`). Each window's consumer
  was made once, and its first error ended it: after the broker restarted,
  the first pull answered "consumer not found" and the reader returned, while
  the runner ran on, enabled and reporting, with no prices and no fills. On
  2026-12-05 that kept the live algo from placing anything for a day and a
  half. Each window is now a `bus::Window`, followed for good: a consumer that
  errs or ends is made again by the runner, waiting 1 s and doubling to 30 s
  while the broker refuses. An account's or a strategy's window takes up after
  the last message it handed, so a fill published meanwhile is handed once;
  the market window takes up at the newest, so no stale price is handed as
  news. A message before the window's next sequence is dropped, so a consumer
  async-nats makes again from the stream's first message (its rule for one
  that has delivered nothing) never hands a quiet strategy's history as new
  fills.

- **`install-services.sh --status` no longer lists galata-exec and its guard
  as twins.** The label a service's launchd job is looked up by was a list of
  kinds that `exec` and `exec-guard` were never added to, so the status found
  nothing of launchd's for either and reported each running container as one
  "not started by launchd". The label is now one rule (`kind:instance` is
  `com.galata.kind.instance`), and the install takes its label from the same
  place.

- **A fill no longer leaves its coin mismatched for a moment** (`galata-exec`).
  The venue's positions and its fills arrive apart, and the books were
  compared with the venue only when positions arrived, so a position stated
  before its fill left the coin mismatched until the next statement, and the
  algo's next order was refused. A coin is now mismatched once the two have
  disagreed for 5 s, compared again after each fill and on the heartbeat,
  and matched again as soon as they agree. A hand trade is therefore stated
  up to 10 s after it, not at once.

- **An algo on a real account hears the fills of an order that never rested**
  (`galata-algo`). A fill bears the venue's order id, which an algo learns
  from an order update; an order that filled at once (immediate or cancelled,
  or priced through the touch) appeared in no open-order set, so no update
  named it and its fills matched nothing the algo had sent. The runner now
  tells such an order `open` before its first fill and `filled` 10 s after
  its last fill where no set shows it resting. On 2026-12-03 an algo's
  stop-loss orders closed positions it never heard were closed.

- **A strategy is no longer unmeasured because galata-markets lacks a price**
  (`fix-strategy-risk-reasons`). The drill-down's `unvalued` entries state
  `units_known`; galata-risk counts only holdings whose units cannot be known,
  and values the rest at its own prices, so one price missing in
  galata-markets no longer hides every strategy's VaR. A reason names its
  holding once, not with the account prefixed twice.

- **A quiet market's candles are no longer judged a subscription shortfall**
  (`judge-quiet-candles-as-held`). A candle is pushed on a trade, so a thin
  market has no bar for minutes on a working connection: `xyz:BABA`, about
  $0.77M a day, first delivered candles 140 s into a connection, against the
  judge's 180 s grace. A `candles` pair not yet delivering whose instrument's
  `quotes` pair is held (`live`, `stale` or `closed`) is no longer counted as
  missing; quotes, funding, a refusal, and candles whose quotes are missing
  too still are, and the finding names capture's own counts. galata-markets
  passes the judge each pair's series and state (`status::PairReport`, not
  shown by `/v1/venues`).
- **A handover is no longer judged a subscription shortfall**
  (`judge-subscriptions-per-connection`). Capture hands over to a fresh socket
  every eight minutes, and its held count starts again at zero on each; the
  health judge's three-minute grace ran from capture's start only, so a capture
  hours old read short in the seconds after every handover. Between 2026-11-27
  and 2026-11-28 that put "holds 7 subscriptions of 27 declared" on the
  watcher's Telegram 86 times, while the archive shows all 27 delivering. The
  grace now runs from the later of capture's start and its current connection's
  opening (`session_age_secs`); with no connection open, the disconnected
  finding speaks instead; a status without the field is judged by its start, as
  before. **galata-markets now passes both openings to the judge**: the copy of
  capture's status it judges kept neither `started_at_micros` nor
  `session_age_secs`, so the restart grace added on 2026-11-27 never applied on
  the deployment either. `/v1/venues` shows what it showed.
- **A connection that dies without closing is found, and its silence is a gap**
  (`capture-recovers-dead-connections`). Measured on 2026-11-25: a change in the
  host's network killed capture's connection inside its container, capture said
  "connected" for minutes, and its 8-minute handover then claimed the dead time
  as covered — 2 min 18 s of nine instruments recorded as watched. Now, for a
  venue that declares how soon it answers its keepalive, an unanswered one
  means the connection is dead: a `session_lost` gap for every pair from its
  own last receipt, and a new connection at once. A handover claims continuity
  only once the replaced connection has shown it is alive after its replacement
  was subscribed; otherwise its silence is a gap up to the subscription. A
  quiet market on a live connection is still not a gap. A protocol ping or pong
  now reaches the loop as `Frame::Control` (`source::Frame` gains a variant; it
  is `#[non_exhaustive]`).
- **A broker that does not answer at capture's start is asked for again**
  (`capture-recovers-dead-connections`). It used to mean a sink that published
  nothing for the rest of the process's life — since the broker moved to the
  host's tailnet name, every capture started while the tailnet was down. Now
  capture archives at once, says once that the broker did not answer, and
  keeps asking after 1, 2, 4 … seconds, never more than a minute apart,
  publishing once it answers with no restart. A broker that answers and refuses
  the identity still stops capture, whether at the start or on a later attempt,
  with the same words.


## [0.1.0] - 2026-09-29

First release, published from `4ad9350`. Nothing was on crates.io before it, so
everything is new.

### Added

**`galata-wire` — the vocabulary, and serde only.**

- `Envelope`, `Event`, `Address`, `Origin`, `Kind`, `Series`, `Ticker`,
  `Venue`, `Market`, `Num`/`Token`, `SCHEMA_VERSION`.
- Token validation (`a-zA-Z0-9_-`, 64 max). **A subject is constructed, never
  interpolated.**
- No float may cross the wire: no float field in the vocabulary, no
  `serde-float` on `rust_decimal`, no float arrow column — three rules, each
  watched failing on its own plant.
- An account's words: the `Account` token (an alias, never an address),
  `Address::Account` and `Envelope::for_account`, `Series::Margin`, and the
  `margin`, `positions` and `accounts` kinds with their `Margin`, `Position`,
  `AccountSeen` and `AccountMode` events. **Additive**; `Address` gains a
  variant.
- An account's history: `fills`, `funding_payments` and `ledger_updates`
  kinds and series, the `Fill`, `FundingPayment`, `LedgerUpdate` and
  `EventsReach` events, and `GapCause::BeyondReach`. `Kind` and `Series`
  serialise `snake_case`, identical for every one-word name and the only
  spelling that agrees with their partition names.

**`galata-segments` — durable parquet segments, and the listing over them.**

- Partitions, the frontier, `overdue_closed`, and a cursor API over segments.
- Useful on its own: it is the crate a reader takes to ask what a record holds
  without taking a capture loop.
- Holds on a root, exclusive for a writer and shared for a reader, on one
  advisory lock released by process exit — `hold`, `hold_shared`, and a
  bounded `wait`. Checked across processes, not only within one.
- Writer-stated footer labels (`write_segment_labelled`, `label`), and
  `overlapping_ranges_by_label` for a store whose partitions several
  independently numbered streams share.

**`galata-broker` — the bus, over NATS.**

- `Publisher`/`Subscriber`, subject roots separated so a dashboard can take
  `status.>` without the market firehose.
- Grants are generated, and `check-grant-coverage.sh` refuses a root granted to
  nobody — the predecessor's inverted-table bug (`allow: []` meaning *allow
  everything*) was reproduced rather than taken on trust.

**`galata-datawatch` — the record, the venue seam, the capture loop, the tape.**

- `Adapter`/`Source` as the out-of-tree extension point: `normalise`,
  `classify` and `wire` are pure, and the loop owns the clock.
- **`capture` is a feature, and the wall is measured, not claimed.** A tree
  built without it links no venue transport at all — 541 crates down to 279 —
  which `check-no-transport.sh` asks cargo about rather than reading from a
  manifest. `galata-tower` takes exactly that build.
- History is walked at boot from the record's latest receipt, and a gap
  published **while running** (a lost session) is filled too: once the bar of
  the loss has closed, capture asks the venue for that ticker and series from
  the gap's start, as its own task so the live loop never waits for it, paced
  and capped like the walk (`Capture::fill_with`, `Capture::fill_step`).
- `walk_candles` per venue: bar widths the walk fetches beside the live
  `candle`, never subscribed live, each for the venue's whole reach on every
  boot, because the venue serves a rolling window of each width. A width the
  venue cannot name, the live width repeated, or a duplicate is refused before
  any request (`Adapter::interval_micros`, `capture::walk_items`).
- `galata-datawatch <venue> --import <dir>`: a rescue of saved venue pages,
  verified against its manifest's sha256 in full before any page is taken,
  then taken through the one path inside the boot, after the restart gap and
  before the walk (`capture::verified_pages`, `History::candle_page`).
- The hyperliquid adapter, including HIP-3 dexes: a per-instrument `dex`, and a
  duplicate ticker across dexes refused at load, naming both.
- The rh-chain adapter: capture at the head, readers bounded at finalized,
  reorgs recorded as rows and joined to what they contradict. A provider URL is
  a secret — `Endpoint` prints a public URL and withholds a held one.
- The rh-crypto adapter: declarable (`poll_secs` required, keys named by
  variable), booted as a poll, every request signed over its path and query.
  **The live endpoint has not been called**: no credentials were obtained and
  none should be; the request is proved against a local server.
- The tape: parquet a `SELECT` can read with no flags, rebuilt deterministically
  — twice over a frozen archive gives identical segment names and identical
  bytes. Every tape segment holds one venue's rows from one receipt day and
  says so in its footer (`galata.venue`, `galata.source_day`); `--replace`
  (`Replace::SourceDays`) removes only the rebuilt venue's segments from the
  receipt days it reads, since a partition is shared by every venue that
  supplies its dataset **and** by every receipt day whose walk reached back
  into its date. It refuses a range that splits a day and a segment missing
  either label, removing nothing.
- `LabelCache`, `Bound::of_cached`, `Reader::open_cached`: a caller asking
  repeatedly reads each segment's label once, not once a call.
- The bounded reader's `Bound` is a position **per venue** (`positions`,
  `of_venue`): each venue numbers its stream from its own process, so one
  position cannot bound two. A tape written before labelling refuses to open,
  replace or pass `check_layout`, naming the remedy — it is a cache: remove it
  and rebuild.
- Configuration from a file or from a vault document, through one validator, so
  a document refuses exactly as a file does. The broker password can come from
  either the environment or the vault.
- `AdapterConfig::for_replay` and `Endpoint::Withheld`: an adapter built for a
  tool that does not connect reads no secret, and a keyed provider it declares
  is named and withheld — never replaced by the public node.
- `galata-watch` judges record age per declared venue, and reports a declared
  venue that has captured nothing — one venue stopping no longer hides behind
  another still writing.
- **The ledger** (`ledger` feature, on by default): perp margin and
  positions per account and dex, snapshotted on a declared cadence into its
  own owner-only root. Accounts are declared by alias under
  `[ledger.account.*]`, their addresses held as secrets and fingerprinted
  with a keyed HMAC in each segment's footer; Hyperliquid sub-accounts are
  discovered and bound by ordinal. It refuses an address in configuration, an
  alias whose address changed, a history it cannot verify, a sub-account
  declared as a master, a dex the venue does not know and a root others can
  read. Hyperliquid only; its shapes were measured on 2026-09-25.
- **The ledger's history** (`ledger-events`): fills, funding payments and
  ledger updates per account, asked forward from the newest recorded on a
  declared `events_secs`, one row per event on read however often a page
  was archived, and the reach judged by evidence. A hole the venue no
  longer holds is a gap, cause `beyond_reach`. A transfer's effect on perp
  margin is stated per dex, a counterparty is named by alias or by
  fingerprint, and no row carries an address or a transaction hash.
  `[ledger] events_secs` is required once a `[ledger]` block is declared.
- **The fold** (`ledger-fold`): books per account, dex and ticker from an
  account's fills, by weighted average, opened at the venue's stated
  `startPosition` with an unknown basis until flat; continuity breaks,
  realised skews against `closedPnl` and snapshot differences reported
  with both figures at declared tolerances (`[ledger]
  fold_position_tolerance`, `fold_relative_tolerance`); funding and fees
  per book, cash flows per dex, and no equity without a mark. The ledger
  writes `ledger-fold-<venue>.json` after each events pass.
- **Derived statistics** (`derive-statistics`): a returns grid of each
  bucket's closing bar, close-to-close volatility annualised by
  √(365 × 86,400 ÷ bucket), correlation per pair with a Fisher interval,
  beta on a reference, and absent cells below a declared floor naming the
  thinner instrument. Every figure carries its n, its backfilled share and
  the tape bound it read to. `galata-derive` prints them as JSON.
- Binaries: `galata-datawatch <venue>`, `galata-ledger <venue>`, `galata-derive`,
  `galata-tape-rebuild`, `galata-retain`, `galata-watch`, `measure`.

**Since this entry was first written** — newest first, each its own change.

- **The lead-lag's one-block peak explained and removed** (`resolve-the-block`).
  With every instrument stamped on the venue's shared block times,
  Hayashi–Yoshida at a shift of exactly 0 understates the correlation (ETH
  0.24 against 0.40 at −25 ms), so the peak fell to −100 ms everywhere.
  `galata-signals leadlag` scans ±1 ms, stores a peak within one block or
  indistinct from it as `lead_ms` 0, and adds `rho_btc_first`,
  `rho_other_first` and `block_asymmetry`.
- **Volatility forecast each day** (`galata-signals realvol`, `forecast-the-volatility`).
  HARQ (Bollerslev, Patton and Quaedvlieg 2016) on each instrument's daily
  realized variance from hourly bars: `sigma_1d`, `sigma_7d`, the day's
  realized `rv_sigma_1d`, `vol_term` (the day's RV over its 30-day mean), and
  the last 60 days' out-of-sample QLIKE of HARQ, yesterday's RV and the 30-day
  mean. galata-research's six-year study found HARQ beat GARCH at 1d on BTC
  and ETH. `derive-the-signals` runs it after `backtest`.
- **The xyz perps' moments keep to their session** (`keep-to-the-session`).
  `galata-signals moments` keeps an `xyz` perp's 5-minute return only when
  both its bars lie wholly in the CME Globex session, as Amaya et al. leave
  out the overnight return: the jump at Sunday's reopen held 93% of XYZ100's
  Σr⁴ on 27 September and made its kurtosis 45. Such rows' params say
  `"session": "external"`.
- **The xyz perps' sessions** (`tag-the-sessions`). `galata-signals basis`
  stores `external_share` for each `xyz` hour, the share of its minutes in the
  CME Globex session that trade.xyz's oracle follows (Sunday 18:00 to Friday
  17:00 New York, less the daily 17:00–18:00 break and the futures holidays,
  which come from the CMES calendar). The premium's `premium_z_30d`, refused
  for `xyz` until now, is taken for an hour wholly in session, against the
  stored hours that were too.

- **`galata-signals --asof <period end> [--redo]`**: compute a given whole
  period, and with `--redo` though it is stored, to repair one stored short.
  The repair is appended with its true computed time, and readers take the
  newest computation of an asof.

- **The stored tails backtested daily** (`galata-signals backtest`,
  Tier 16). For each fitted horizon and instrument, the last 90 days of `tail`
  rows against the bars they forecast: at 97.5%, the hit rate, Kupiec,
  Christoffersen's conditional coverage and DQ (`gr.models.evaluate`), and
  Acerbi and Székely's Z2 for the ES; at 99%, the hit rate, Kupiec and
  conditional coverage. It needs 250 matched forecasts.

- **Each instrument's next-bar tail** (`tail`, Tier 16). Every fitted horizon
  of `varcov` writes VaR 99%, VaR 97.5% and ES 97.5% (Basel FRTB) by filtered
  historical simulation: the walk's σ̂ₜ₊₁ and the margins' standardised
  residuals, a year of them and at least 1,000, so the fat tail is the data's.
  The ES/VaR ratio says how heavy it is.

- **Abnormal activity every hour** (`galata-signals activity`, Tier 16). Per
  instrument: the hour's notional, trade count and average trade size; their
  robust z and the notional's rank against the same hour of day on the same
  kind of day (weekday or weekend) over the signal's stored 28 days; and the
  share of notional in trades above the previous day's 95th-percentile size.
  `derive-the-signals` runs it after `leadlag`.

- **BTC's lead over each instrument, every hour** (`galata-signals leadlag`,
  Tier 16). The shifted Hayashi–Yoshida correlation of mid prices
  (galata-research `gr.leadlag.lead_lag`) to ±30 s: the lead in ms, ρ at the
  lead and at zero, and the lead/lag ratio, with a flag when the lead is within
  one block. `derive-the-signals` runs it after `cascade`.

- **Forced closures inferred every hour** (`galata-signals cascade`,
  Tier 16). Per instrument, from the marks' 1-minute open interest and price:
  long liquidations (price and open interest both falling, robust z ≤ −4)
  and short squeezes (price up, open interest down), clustered into events
  that each close at least 1% of open interest, sized as an upper bound.
  `derive-the-signals` runs it after `moments`.
- **Realized skewness and kurtosis every day** (`galata-signals moments`,
  Tier 16). Per instrument, from 5-minute log returns once a UTC day has
  closed: Amaya, Christoffersen, Jacobs and Vasquez's daily realized
  volatility, skewness and kurtosis, and their 7-day means. galata-research
  gains `timeseries.realized_moments`. `derive-the-signals` runs it after
  `flow`.
- **The order flow every hour** (`galata-signals flow`, Tier 16). Per
  instrument: Cont, Kukanov and Stoikov's order-flow imbalance over 10-s
  buckets, normalised by depth, with its price-impact slope and R²; the
  trade imbalance by aggressor and its R²; and the time-weighted queue
  imbalance with its share beyond ±0.5. galata-research gains
  `liquidity.ofi` and `liquidity.impact`. `derive-the-signals` runs it after
  `basis`.
- **The basis every hour** (`galata-signals basis`, Tier 16). From the tape's
  marks, per instrument: the venue's premium, time-weighted and winsorised,
  with its median; mark against oracle in bps; the hour's open-interest log
  change and its dollars; and a robust z of the premium against the signal's
  own 30 days, on the main dex only. `derive-the-signals` runs it after
  `liquidity`.
- **The monitor's alarm reaches the operator** (`surface-the-monitor`). When
  `[watch] monitor_alarms = true`, `galata-watch` reports a horizon whose
  newest `monitor` run alarmed, naming the pair and the bar its correlation
  changed at: Wied and Galeano's change-point estimate, now stored in the
  monitor's params as `change` and `change_at`. The tower's Signals panel
  shows the monitor per horizon. `watch::Thresholds` and `config::Watch` gain
  the switch.
- **A sequential correlation monitor** (`monitor`, Tier 16). Each fitted horizon
  writes Wied and Galeano's (2013) monitor of every pair's correlation over
  calendar epochs (5m 7 days, 1h 30, 4h 90), with the epoch before as the
  baseline. It uses galata-research `corr.monitor` (Bonferroni over the 15
  pairs, α 0.05, γ 0.25). The measures are `wied_galeano_ratio` (≥ 1 is an
  alarm) and `wied_galeano_alarm`, which bound the chance of any false alarm
  per epoch where the half-hourly `constancy` test cannot.

- **A correlation regime flag** (`flag-the-correlation-regime`).
  `galata-watch` reports a fitted horizon whose two newest `constancy` windows
  both have an Engle–Sheppard p-value below the new, optional
  `[watch] max_constancy_p` (the config suggests 0.001: a test repeated every
  half hour on overlapping windows alarms far more often than its nominal
  level). `watch::Thresholds` and `config::Watch` gain the field.

- **Whether the correlation stayed constant** (`constancy`, Tier 16). Each
  fitted horizon writes Engle and Sheppard's (2001) test of constant
  correlation: `engle_sheppard_stat` and `engle_sheppard_p` over the last 30
  days of its standardised returns, against the declared R (galata-research
  `corr.constancy`, White-robust, 5 lags). A small p is CCC failing.

- **The fitted matrix is reconciled against `derive`** (Tier 16's
  cross-check). `galata-signals varcov` stores `correlation_target`, the R̄ a
  fitted horizon reverts to (from galata-research's `walk_forward`), and
  `galata-watch` compares each pair's newest R̄ with `derive`'s equal-weight ρ
  over the same window. A gap in Fisher z above the new, optional
  `[watch] max_correlation_target_gap` is a finding naming the pair, both
  figures and the gap. `watch::Thresholds` and `config::Watch` gain the field
  and lose `Eq`. `derive::tape::bars_from_tape` reads a venue's candles once
  for several horizons.
- **Liquidity every hour** (`galata-signals liquidity`, Tier 16): the
  time-weighted quoted spread and touch depth, the effective spread (volume-
  and equal-weighted), 5 s price impact, 24-hour Amihud, and a robust z of the
  spread against the signal's own stored week. `derive-the-signals` runs
  `varcov`, `carry`, `jumps` and `liquidity`.
- **Jump flags at every 5m close** (`galata-signals jumps`, Tier 16): the
  last bar's Lee–Mykland statistic and flag, over 24 hours the flagged bars by
  sign, Huang and Tauchen's jump share and its ratio z, the signed jump
  variance shares, and a decaying jump intensity. `derive-the-signals` runs
  `varcov`, `carry` and `jumps`.
- **Funding carry, hourly** (`galata-signals carry`, Tier 16). It writes the
  settled carry over 24h, 7d and 30d, the excess over each dex's declared
  interest-only baseline, a 7-day z-score, positive and at-baseline shares,
  carry over volatility, and the live rate as a nowcast. A trailing figure
  under 90% settled coverage is absent, naming the last settled hour.
  `derive-the-signals` now runs `varcov` then `carry`; one refusal does not
  stop the other, and the run fails after both, naming it.
- **The tape holds market-data signals, `kind=signals`** (Tier 16). A signal
  is computed, not projected, so it is a record that lives only on the tape.
  - `Kind::Signals` in `galata-wire`, addressed `Addressing::Market`, is the
    first dataset under that level. **API:** `Kind` gains a variant, and
    `Kind::ALL` is 20 long.
  - `galata_datawatch::signals` owns the dataset: its schema (one row per
    value, with `value` and `n_eff` its only floats), its labels
    (`galata.writer`, `galata.run_id`, `galata.code`), and `write`, one
    time-cursor segment per asof date at the run's `computed_micros`.
  - `--replace` plans over the projected datasets only, so it never lists,
    refuses on, or removes a signal.
  - `check_layout` compares a signal's ranges per writer, not per venue.
  - Retention recognises `signals` as its own family, with no horizon, so the
    tape's horizon never expires one.
  - **Rebuild every binary that lists the tape before the first signal is
    written.** An older `galata-watch` reports the directory as an unknown
    dataset every hour.
- **Signals are computed and committed on a schedule** (Tier 16,
  `derive-the-signals`).
  - `py/signals` is a uv project of its own, with galata-research pinned by
    commit. `galata-signals varcov` computes Σ per declared horizon (5m, 30m,
    1h, 4h, 1d and 1w) with `gr.models.corr`, from the last closed bar. It
    appends only when a bar of that width has closed, and writes a refusal as
    `absent` rows.
  - `galata-signals-commit` (a new binary) refuses a hand-off that is not the
    signals schema exactly (a LargeUtf8 is a refusal, not a cast), then
    writes it through `signals::commit`.
  - The lane's flow `derive-the-signals` runs both at :15 and :45, holding
    `galata-record`. `run-service.sh flows` syncs `py/signals` from its lock
    before serving.
  - Measured on the record on 2026-09-28: 216 rows (6 horizons × 21
    covariances and 15 correlations) in about 100 s, most of it reading 1m
    candles.
- **Signals derived from the covariance matrix**, in the same run and at the
  same asof: `beta` to BTC and its idiosyncratic share, `absorption` (n = 1,
  on Σ and on R), `surprise` (the last bar against the Σ forecast before it:
  Mahalanobis, its χ² percentile, magnitude and correlation surprise), and
  historical `turbulence`. A second one-origin walk at the previous close
  supplies Σ_{t|t−1}, and the stored `varcov` rows are unchanged by it
  (pinned by a test).

- **`galata-compact --closed-hours`**, which the lane now runs hourly at :20:
  today's hours that ended at least 5 minutes ago are compacted as closed days
  are. On a copy of the live archive, today's partitions went from 130,906
  segments to 2,299 with every row kept, and a frontier listing from 416 ms to
  9 ms. The open hour is never read.
- **A BUILD section in `install-services.sh --status`**: each workspace
  binary, and the tower's installed copy, is listed as current or as STALE,
  naming the first commit after its build that touched its sources. A commit
  to docs, tests or scripts makes nothing stale. The installer now copies the
  tower with `cp -p`, so the copy keeps its build time.
- **`--check-config [path]` on every binary that reads the document**, and
  `scripts/vet-config.sh` to ask them all (named `check-config.sh` until
  the gate took it for a guard and failed on its usage line). Each binary judges the document
  with its own rules and prints `ok` or `refused: <reason>` before doing
  anything else. The document is parsed strictly, so a key a newer build added
  is refused by every older one. The script asks every deployed binary about a
  candidate before it is written. A build that predates the flag is reported
  as unable to tell, never as accepting. The tower is asked only when its
  `--version` lists the flag, because an older tower ignores arguments and
  serves.

- **`ledger.tape`: the ledger, projected into typed datasets.** When
  declared, the ledger process writes each polled account's fills and funding
  payments on every fold pass, from the rows the fold already reads
  (normalised, one per identity, our own counterparties aliased), to
  `<tape>/venue=<v>/account=<alias>/kind=<kind>/rows.parquet`. Each file is
  rewritten whole and committed by rename (`galata_segments::write_file`,
  new), and an empty kind is still a file, with zero rows. The root is held
  owner-only (`0700`, refused otherwise), never under the market tape, and no
  address names any path. Optional, and nothing is written when absent.
  **Rebuild every binary that reads the document before writing the key**: `[ledger]` is parsed by capture, the tower and the lane's tools as well as the ledger, and each refuses a key it does not know. It also projects
  margin (per dex), positions and ledger updates. Ledger updates are written
  long, one row per (update, dex it moved): an update that moved nothing is
  one row with a null dex, one this build cannot read says
  `effect_known = false`, and a counterparty is an alias or a fingerprint,
  never an address.

- **`walk_funding_days`: settled funding walked to a stated depth.** Declared
  per venue, it makes the funding walk ask that many days back on every boot,
  paged forward to now, instead of resuming from the record's receipt clock.
  That clock reached back only to when capture began, while Hyperliquid holds
  BTC's settlements from 2023-05-12. Refused by name outside 1..=3,650 days,
  or on a venue whose `funding` is not declared. Measured cost at 1,300 days:
  about 194 pages across six instruments, 44.8 KB each, about 40 s. Optional,
  and off when absent. **Rebuild every binary that reads the document before
  writing it**, since each refuses a key it does not know.

- **`galata_segments::ListingCache`: a quiet directory is listed once.**
  Each directory's entries are cached by its own mtime, which POSIX `rename`
  moves. A cached listing is trusted only when it is more than `RACY_MARGIN`
  (2 s) older than the newest directory in the same walk. That is Git's
  "racily clean" rule, on the filesystem's own times, with no clock read.
  `LabelCache` now holds one, so `Bound::of_cached` reads no quiet partition.
  Over 2,230 candle partitions its warm cost went from 108 ms to 19 ms. The
  cache also answers `unwritten`, instead of a second walk, and
  `unwritten_cached` is new.

- **`capture.settle_secs`: the bars closed while running are settled.** The
  stream never sends a candle final and the walk runs at boot, so a running
  capture held forming rows and no closes (11 BTC finals in 15 live hours).
  Every `settle_secs`, each instrument and candle width whose bar has closed
  since its last settle is asked for through the fill queue, paced, retried
  and taken through the one path as a gap fill is. Optional and off when
  absent; **rebuild every binary that reads the document before writing it**,
  since each refuses a key it does not know.

- `Mark.mid` and `Mark.premium` in `galata-wire` (`#[serde(default)]`, so an
  envelope serialised before them still reads), carried by the Hyperliquid
  adapter from `midPx` and `premium`, and two tape columns, `marks.mid` and
  `marks.premium`, appended after `open_interest`.

### Changed

Made during development, against what this entry describes above. Nothing was
published before them, so "breaking" is relative to that, not to a release.

- **BREAKING: the walk paces by the venue's weight** (`pace-by-the-venue-weight`).
  `Budget.requests_per_minute` is now `Budget.weight_per_minute`, and each
  `Paging` states a `RequestCost { base, per_rows }` (`Paging::costing`); a
  venue that counts requests keeps the default weight of one. Hyperliquid
  declares candles 20 + 1 per 60 bars and funding 20 + 1 per 20 rows, from its
  docs; it had been paced 20–45× over its 1,200 a minute. Each call waits its
  own expected weight at the share. A 429 is a wait (`Retry-After`, else a
  minute), then the same page, at most three times at boot; a throttled fill
  holds every fill. `FetchResult`'s error is now `FetchFailure`.
- **Only the live width is walked before the subscription.** `walk_candles`
  and `walk_funding_days` are asked as history fills inside the live loop
  (`Capture::fill_history`), capped by `walk_cap` pages each and logged on
  completion, so a restart's hole no longer grows with the declared depth.
  A history fill that reaches the cap logs an error and capture continues.

- **`galata-segments`: a segment already present byte for byte is left
  alone** (`leave-an-identical-segment`). `SegmentWriter::finish` compares
  the new segment with the file at its final path, by size and then by bytes.
  When they are identical it discards its temporary and returns the existing
  path, with no sync and no rename, so the file keeps its mtime and inode. The
  hourly `--replace` projection re-derives about 10,000 identical segments: on
  a clone of production it went from 162 s to 41 s, and from 10,047 segments
  touched to none. `write_file` is unchanged.

- **Constant correlation at 5m, 1h and 4h** (`declare-constant-correlation`,
  the operator's choice). `varcov` accepts `corr = "ccc"` (Bollerslev 1990: R
  is the refit window's correlation of the standardised returns, a = b = 0),
  and `signals.toml` declares it for the fitted horizons, with the registered
  and the six-instrument evidence in the comment. Rows are labelled
  `garch-t/ccc` and `gjr-t/ccc`. Stored DCC rows are unchanged.

- **`Funding.premium`: settled funding carries the premium it was computed
  from.** `galata-wire`'s `Funding` gains `premium: Option<Num>`
  (`#[serde(default)]`, so an envelope serialised before it still reads), and
  the tape's funding dataset appends a `premium` column after `next_micros`.
  Hyperliquid carries it as printed on `fundingHistory` rows and on the live
  asset context. It cannot be recovered from the rate: the rate is the premium
  plus a clamped interest term, so while the clamp does not bind the rate is
  the floor (13 distinct rates over 48 distinct premiums in BTC's last 48 hours
  on 2026-09-26). **A struct literal of `Funding` must add the field.** Tape
  files written before this lack the column until a rebuild. A polars scan
  whose first file lacks it refuses, which galata-research now tolerates.

- **rh-crypto's `best_bid_ask` decoder accepts each price as a JSON string or
  a JSON number**, keeping the digits exactly (never through a float).
  Robinhood's published OpenAPI document types them as numbers, and the
  decoder took strings only, so a live answer spelled that way would have been
  archived and never normalised. Anything else is refused as a shape error
  naming the field. The same document settles that v1, the path kept, has
  `price` (the midpoint) and no `quantity`, and that its spreads are
  percentages of the mid. `Quote::{bid,ask}_spread` are documented as being in
  the venue's own unit.

- A queued fill is identified by its ticker, series **and width**, so a
  settle's 1h fill does not widen its 1m fill.

- **A Hyperliquid candle is final when its receipt is at or past the close
  the venue states (`T`), whichever path carried it.** A walked page's newest
  bar was filed final while still forming; it is now forming. A candle
  without `T` is refused by name.
- **Derived statistics judge backfill by whether capture was heard at the
  close**: a forming row of the same ticker and width within one bar width of
  it. The stream never sends a bar final, so a receipt test marked every
  final bar backfilled. A row flagged final before its own close no longer
  fills a slot, so rows already on the tape under the old flag are safe
  without a rebuild.

- **Hyperliquid's `midPx` is no longer filed as the index.** `activeAssetCtx`
  prints a book midpoint and no index, and `Mark.index` had carried the one as
  the other, so the tape's `marks.index` was the mid and every mark-to-index
  basis read from it was a mark-to-mid basis. `index` is now `None` on this
  venue. **A tape rebuild corrects every captured day**; the archive holds the
  bytes.

### Fixed

- **The signal calculators read the tape while the projection rewrote it**
  (`hold-the-tape`). `galata-signals` now holds galata-segments'
  `.compact.lock` shared around every calculator, so a projection in progress
  is waited out (up to 50 minutes). Without it the :45 run saw today's
  partition projected and yesterday's not yet, and read a 40-minute hour as
  whole.

- **The hourly and daily signals computed periods the tape did not yet hold
  whole** (`wait-for-the-tape`). The tape is projected at :40, so a run at
  :15 saw the hour to :00 without its last 20 minutes, stored it, and never
  recomputed it. `basis` was absent every hour, and `flow`, `liquidity`,
  `carry` and `moments` were computed short. Each now takes the latest period
  whole on the tape as well as by the clock (`galata_signals.frontier`). Rows
  already stored are not rewritten.

- **The time between a restart and the live subscription is a gap.** The
  restart gap is published before the boot walk, and the walk runs before
  the stream is subscribed. On 2026-09-28 that left ~58 s with no quotes or
  trades and no gap row, after 2.7 s of `downtime`. Every pair whose last
  accounting is a published gap now gets a second gap, from its end to the
  moment subscriptions are sent, with the same cause: `downtime` after a
  restart, `session_lost` after a reconnect's backoff. Walked candles and
  funding are covered by the walk and get none. The end is the send, never a
  first frame, so a quiet market is still never a gap. Gaps no longer
  overlap: a gap starts at the later of covered and already gapped.
- **A walk request that failed is no longer reported as covered.** On
  2026-09-28 the funding walk met 429 on every instrument and its outcome read
  `covered 1300d`, and the refused 1h, 4h and 1d candle pages read their
  whole reach. `WalkOutcome` now carries `failed` (`FailedFetch`: ticker,
  range, the venue's error). `reached` stops at the earliest failed start. A
  forward walk stops the failing instrument at that page. The report says
  `came back short` and is logged at error. The exit code stays zero: the
  venue refused it, and under `KeepAlive` a restart would ask again into the
  same refusal. **API:** `WalkOutcome` gains a public field, and
  `FailedFetch` is new.
- **`install-services.sh` waits for launchd to unload the old job** before
  loading the new one. `bootout` can return while the process is still
  exiting, and the `bootstrap` that followed failed with `5: Input/output
  error`, leaving the service unloaded (twice on 2026-09-27, both on the lane).
- **`galata-watch` holds both stores shared while it judges**, waiting up to
  50 minutes for a writer. Without the hold, it could judge a compaction or a
  replacing rebuild mid-run and report an interrupted compaction that was
  only an unfinished one.
- **A replacing tape rebuild no longer removes before it writes.** The hourly
  projection's `--replace` deleted four receipt days' segments and wrote their
  replacements after, so for 67 s of each run the tape listed 16 segments
  instead of 6,729 (measured on a copy of the real record). Readers take no
  hold, so they saw the hole: the tower logged it hourly as its bound going
  backwards. A failed write would have left the days missing until the next
  run. The run now commits first and removes the planned segments after,
  never one it just wrote.
- **Compaction no longer deletes fetched pages it took for leftovers.** It
  removed every segment another contained by range, unmerged, on the premise
  that only an interrupted compaction nests ranges. A page fetched while a
  live segment spans its time (the settle's `candleSnapshot`, a walk's
  `fundingHistory`) sits inside that range and holds rows of its own. A copy
  of one day's candles compacted from 402 fetched pages to 202. A contained
  segment is now removed only when every row is proven to be in its
  container, and merged otherwise. `galata-watch` stops reporting those pages
  as an interrupted compaction. **Rebuild every binary before the next
  nightly run** (`cargo build --release --workspace --bins`): `galata-watch`
  carries the same rule, and the one left behind failed each hourly judge on
  the pages the fix keeps. Pages already lost can be walked again where the venue still
  serves them.

### The two clocks, which every user meets

`recv_micros` is ours and `at_micros` is the venue's. Coverage, gaps and
latency are measured in the first; the tape is sorted by the second. They are
not interchangeable and nothing in these crates pretends they are.
