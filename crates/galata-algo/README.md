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
  through one consumer; its own paper account's events; the newest rows of the
  signals it declares, from galata-markets, each once per new `asof` and step
  ahead `h` (a forecast of several steps is handed as one row per step, each
  with its `h` and `target_micros`); and its timer. One at a time, never
  concurrently.
- **Its instruments' terms**, readable in any callback as
  `ctx.terms(venue, ticker)`: the size step (`lot_size`), minimum size,
  minimum notional and tick of each instrument it declares, read from
  galata-markets' instrument list (`/v1/instruments?venue=`) at the runner's start, one at a time and without holding the
  start up, each not read read again (15 s, doubling to 5 min) until galata-markets
  answers, and replaced by each newer instrument message the market window
  carries; `None` until known. An algo sizes its
  orders by them, as galata-markets checks them.
- **Its orders go through galata-markets alone**, each under its record's
  strategy and on its record's paper account whatever it asks, with a client
  id `<name>-<run>-<seq>` no other run of it shares. galata-markets checks
  every one again: the record, the account, the strategy, the enabled flag and
  the algo's rate.
- **It follows its enabled flag**: while disabled it is handed nothing and
  sends nothing; enabled, it is started with its account as it stands.
  Disabling, from the desk or the operator, cancels its resting orders in
  galata-markets and keeps its positions.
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
last failure. No size, price or cash.
