# galata-algo

**The algo runner** (`add-algo-runner`): it hosts one algo, written in a
private repository, against Galata's bus and paper venue. The runner is
public; the algos are not, and this repository names none of them.

```text
  galata-datawatch (public)              a private repository
  +-------------------------------+      +--------------------------------+
  | galata-algo                   | <--- | depends on it by git tag       |
  |   trait Algo, the runner      |      | its algos: impl Algo           |
  |   the bus, as `algos`, reads  |      | main: registers them, runs one |
  |   galata-markets, every order |      | its own image, one container   |
  +-------------------------------+      | per algo: --algo <name>        |
                                         +--------------------------------+
```

## What a runner does

- **One algo per process**, named at its start with `--algo <name>`, as
  `algo:<name>` with that algo's own galata-markets token.
- **Its inputs**: the market data it declares, from the bus's market window
  through one consumer; its own paper account's events (on a real account,
  its strategy's window and the account's balances and margin); the newest rows of the
  signals it declares, from galata-markets, each once per new `asof` and step
  ahead `h` (a forecast of several steps is handed as one row per step, each
  with its `h` and `target_micros`); and its timer. One at a time, never
  concurrently.
- **Its windows are followed for good** (`bus::Window`): a consumer the broker
  loses, at a restart of the broker say, is made again by the runner, waiting
  1 s and doubling to 30 s. Its account's or strategy's window takes up after
  the last message it handed, so nothing is missed or handed twice; the market
  window takes up at the newest, so no stale price is handed.
- **Its instruments' terms**, readable in any callback as
  `ctx.terms(venue, ticker)`: the size step (`lot_size`), minimum size,
  minimum notional and tick of each instrument it declares, read from
  galata-markets' instrument list (`/v1/instruments?venue=`) at the runner's start, one at a time and without holding the
  start up, each not read read again (15 s, doubling to 5 min) until galata-markets
  answers, and replaced by each newer instrument message the market window
  carries; `None` until known. An algo sizes its
  orders by them, as galata-markets checks them.
- **Its instruments' fees and funding** (`add-algo-market-helpers`), readable
  in any callback: `ctx.fees(venue, ticker)` is the venue's fee rule for an
  instrument it declares, and `ctx.funding(venue, ticker)` a perpetual's
  funding as its venue last stated it. The runner follows funding for every
  declared instrument whether or not the algo declared that kind, and hands
  no funding event the algo did not declare. See
  [Fees and funding](#fees-and-funding).
- **Its orders go through galata-markets alone**, each under its record's
  strategy and on its record's paper account whatever it asks, with a client
  id `<name>-<run>-<seq>` no other run of it shares. galata-markets checks
  every one again: the record, the account, the strategy, the enabled flag and
  the algo's rate.
- **It follows its enabled flag**: while disabled it is handed nothing and
  sends nothing; enabled, it is started with its account as it stands.
  Disabling, from the desk or the operator, cancels its resting orders in
  galata-markets and keeps its positions.
- **A position resynced to the venue's is a reset** (`resync-algo-to-venue`):
  on a real account, galata-exec takes a trade the algo did not place, in an
  instrument it alone trades, as the algo's own, and sets its position to the
  venue's where a difference stands that no fill explained (see
  [execution](../../docs/execution.md)). The runner hands the position set
  through `on_account`, then calls `on_resync(ctx, instrument, book)` once for each
  resync newer than the algo's last start, only while it is enabled. The
  default does nothing; an algo that keeps a level, an entry or orders sized
  for the old position rebuilds them there. The runner itself sends and
  cancels nothing.
- **A failure stops it alone**, in its report, and the runner exits for its
  service manager to start again. It keeps nothing on disk: a restart starts
  from the bus and galata-markets.

## Depending on it

The private repository pins a tag of this repository:

```toml
[dependencies]
galata-algo = { git = "https://github.com/sercanatalik/galata-datawatch", tag = "v0.2.0" }
galata-wire = { git = "https://github.com/sercanatalik/galata-datawatch", tag = "v0.2.0" }
```

Its binary registers its algos and hands over to the runner:

```no_run
use galata_algo::{Algo, Book, Ctx, Declared, Order, Registry, Scope, SignalAsk};
use galata_wire::{Envelope, Event, Kind};

/// Buys a little of its scope's instrument under the bid whenever the 1d
/// correlation is low.
#[derive(Default)]
struct Placeholder {
    low: bool,
    resting: Option<String>,
}

impl Algo for Placeholder {
    fn declare(&self, scope: &Scope) -> Declared {
        Declared::market(scope.instruments(), [Kind::Quotes])
            .with_signals([SignalAsk::new("varcov", "1d")])
    }
    fn on_start(&mut self, _ctx: &mut Ctx, book: &Book) {
        self.resting = book.open_orders().first().and_then(|o| o.client_id.clone());
    }
    fn on_signal(&mut self, _ctx: &mut Ctx, row: &galata_algo::SignalRow) {
        self.low = row.value.is_some_and(|v| v < 0.2);
    }
    fn on_market(&mut self, ctx: &mut Ctx, envelope: &Envelope) {
        if let Event::Quote(q) = &envelope.event
            && let Some(bid) = q.bid_px
            && let (Some(venue), Some(ticker)) = (envelope.venue(), envelope.ticker())
            && self.low
            && self.resting.is_none()
        {
            let size = "0.001".parse().unwrap();
            let order = Order::limit_buy(venue.as_str(), ticker.as_str(), size, bid);
            self.resting = Some(ctx.place(order));
        }
    }
}

fn main() -> std::process::ExitCode {
    galata_algo::main(
        Registry::new().register("placeholder", || Box::new(Placeholder::default())),
    )
}
```

It is started as `galata-algos --algo <name> --markets http://<tailnet>:<port>`,
reading the bus's address and the status folder from the deployment's
document, and its token (`GALATA_MARKETS_TOKEN_ALGO_<NAME>`) and the `algos`
bus password from the secrets handed to it. Its image is built in the private
repository and named only in the deployment's `var/` configuration
(`GALATA_ALGOS_IMAGE`); `scripts/run-service.sh algo <name>` starts it.

## What it reports

`algo-<name>.json` in the status folder: whether it is enabled and running,
when it last heard the market, its last order's client id and answer, and its
last failure, and the last reset it was handed (`last_reset`: the instrument
and the time). No size, price or cash.

It also carries the counters the algo declared, with their counts since the
run began, and the algo's **params**: what it declared and the value of each
it runs with. galata-markets serves both with the algo's record, and a reader
such as galata-controlroom draws them without knowing any by name.

## Params, classes and limits

An algo declares what it can be tuned by with `Declared::with_params`
(`add-algo-params`). Each param has a kind (`usd`, `decimal`, `percent`,
`int`, `bool`, `choice`), a default, an allowed range or list, a group and a
help line, and states three things a reader acts on:

```text
  per       algo | class | instrument   one value, one per asset class, one per instrument
  applies   live | at start             read in the next callback, or from the next enable
  riskier   higher | lower | neither    a change the other way is accepted while enabled
```

```no_run
use galata_algo::{Ctx, Declared, ParamSpec, Per, Riskier, Scope, Typed};
use galata_wire::Kind;

fn declare(scope: &Scope) -> Declared {
    Declared::market(scope.instruments(), [Kind::Quotes]).with_params([
        ParamSpec::usd("budget", "200")
            .range("50", "400")
            .per(Per::Class)
            .riskier(Riskier::Higher)
            .group("Sizing")
            .help("The daily volatility budget of one instrument's cap"),
        ParamSpec::int("stop_levels", 3).range("2", "6").riskier(Riskier::Higher),
    ])
}

fn size(ctx: &Ctx, venue: &str, ticker: &str) -> Option<galata_wire::Num> {
    let Typed::Num(budget) = ctx.param_for("budget", venue, ticker) else {
        return None;
    };
    // Never more than the limits in force for this instrument's class.
    let cap = ctx.limits_for(venue, ticker).map_or(budget, |l| budget.min(l.instrument_usd));
    Some(cap)
}
```

- `ctx.param(name)` and `ctx.param_for(name, venue, ticker)` read the record's
  value where one is set and fits the declaration, else the default. Reading a
  name the algo did not declare is its failure, as an undeclared counter is.
- A declaration that contradicts itself (a name twice, a default outside its
  range) refuses the runner's start, naming the param.
- `ctx.class(venue, ticker)` is the asset class the operator stated on the
  scope entry. A change of class is a change of scope and restarts the runner.
- `ctx.limits()` gives the record's default limits; `ctx.limits_for(venue,
  ticker)` the limits in force for that instrument after its class's figures.
  Both follow the record as it changes, without a restart.

## Fees and funding

What an order costs and what a position pays to be held, so that an algo
prices and exits net of them (`add-algo-market-helpers`).

```no_run
use galata_algo::costs::{fee, funding_to_next, round_trip};
use galata_algo::Ctx;
use galata_wire::Num;

/// The least take-profit distance worth resting, and what the position
/// held would pay at the next funding.
fn costs(ctx: &Ctx, venue: &str, ticker: &str, position: Num, mark: Num) -> Option<(Num, Num)> {
    // No rule for this venue: no figure, never a zero.
    let rule = ctx.fees(venue, ticker)?;
    // An order of 0.5 resting at `mark`: what the paper venue would charge it.
    let half: Num = "0.5".parse().unwrap();
    let resting = fee(&rule, mark, half, true, None);
    assert_eq!(resting.rule, "base", "the venue's base tier, not the account's own");
    // Resting in, resting out: the exit must be at least this far, as a
    // fraction of the entry, to pay both fees.
    let least = round_trip(&rule, half * mark, true, true)?;
    // Funding, judged by its age before it is used.
    let funding = ctx.funding(venue, ticker)?;
    if ctx.now_micros() - funding.stated_micros > 2 * funding.interval_micros {
        return None;
    }
    Some((least, funding_to_next(&funding, position, mark)))
}
```

- **`ctx.fees(venue, ticker)`** is the venue's rule for an instrument the algo
  declared: its maker and taker rates, any fixed charge on a taking fill, and
  any cap on an option's fee. `None` on a venue with no rule, or for an
  instrument it did not declare; the runner never fails for want of one.
- **The rule is the venue's base tier**, named `base` on the rule and on every
  fee computed from it. A real account's own tier can differ, and nothing on
  the bus states it. It is the rule the paper venue charges
  ([`galata_wire::costs`](../galata-wire/src/costs.rs)), so on a paper
  account `fee` is exactly what the fill will be charged.
- **`fee(rule, price, size, makes, index)`** is one order's fee; `index` is an
  option's underlying index, which a rule that charges an option on its
  underlying's notional needs.
- **`round_trip(rule, notional, entry_makes, exit_makes)`** is the least
  distance between an entry and its exit that pays both fees, as a fraction of
  the entry price, rounded up. It is for a perpetual or spot position; an
  option's cost is each leg's `fee`.
- **`ctx.funding(venue, ticker)`** is a perpetual's newest stated rate, the
  interval it is for, when it is next paid and when it was stated. `None`
  before the first is known. Hyperliquid pays on the hour; Derive settles
  continuously, so its `next_micros` is `None` and the rate is for one hour.
  The runner applies no bound on its age: the algo does.
- **`funding_to_next(funding, position, mark)`** is what the position pays
  (negative) or receives (positive) at the next payment, signed as the venue
  signs a funding payment.

Every figure is a function of what it is handed, in decimals: the same in a
live run, a test and a replay.

## Option chains

A scope entry may name an option chain instead of an instrument:
`{"venue": "derive-xyz", "chain": "BTC", "max_days": 30}`. It admits every
option of that underlying the venue lists as active and expiring within the
horizon at the time of an order, so the options it may trade change every day
without the scope changing or the runner restarting.

```no_run
use galata_algo::{ChainListing, Ctx, Instrument};

/// What an algo's `on_listing` might do: each option newly admitted, and each
/// no longer (delisted, expired, or past the horizon), arrive here;
/// `ctx.chain_options(venue, underlying)` is the whole current set, readable
/// in any callback.
fn on_listing(ctx: &mut Ctx, listing: &ChainListing) {
    if let Some(option) = listing.listed.iter().find(|o| o.right == "put") {
        ctx.follow(Instrument::new(&listing.venue, &option.ticker));
    }
}
```

- **A chain's options are not followed until the algo asks.** `ctx.follow`
  has galata-markets add the option to the shared watchlist; once capture
  follows it, the algo is handed its market data of the kinds it declared,
  and its terms. A follow of an option no chain admits, or one the watchlist
  refuses (past the venue's limit, say), comes back to `on_refused` under the
  id `follow:<venue>:<ticker>`.
- **Listings come every minute** from galata-markets (`GET
  /v1/algos/{name}/chains`), as what changed: the first reading lists every
  option, later ones only the difference. Listings read while the algo is
  disabled are kept for `ctx.chain_options`, and handed from the start on.
- **The runner refuses an order past the horizon itself**, by the expiry day
  the option's name states; galata-markets judges it again by the venue's own
  expiry time and listing.
- A chain may state a class, which every option it admits takes for its
  limits and params.
