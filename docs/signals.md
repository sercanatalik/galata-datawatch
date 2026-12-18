# Signals

The newest computed signals, for any client with a token (`signal-access`,
`add-algo-runner`): the tape's `kind=signals` rows, never connecting to the
bus or reading the tape itself.

```text
GET    /v1/signals/latest?signal=varcov&horizon=1d[&measure=correlation][&ticker=BTC][&h=1]
```

```sh
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://<tailnet>:8780/v1/signals/latest?signal=realvol&horizon=1d&ticker=SOL"
# each asset class's state: -1, 0 or +1 (crypto, equities, commodities, bonds, usd)
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://<tailnet>:8780/v1/signals/latest?signal=macro&horizon=3h&measure=state"
```

- **One row per measure, instrument or pair, and step ahead `h`**: the
  greatest `asof`, then, for a close computed more than once, the latest
  `computed_micros`. Each row gives `value`, or `null` and `absent` saying
  why, with `h`, `target_micros`, `asof_micros`, `computed_micros`, `model`,
  `run_id` and `params` (the calculator's JSON, parsed). A multi-step
  forecast answers one row per `h`; `h=` asks for one. A signal that stops writing some `h` leaves its last rows
  answerable until they leave the lookback. A signal and horizon with no row
  in the lookback is 404, naming them.
- **Answered from memory.** galata-markets folds the lookback
  (`[markets] signals_lookback_days`, 7) once at its start, then every
  `signals_refresh_secs` (30) reads only the segments computed since, by their
  names. A newly committed run is answered within one refresh; a poll reads no
  file, however many clients poll.
- **Written by one calculator.** Every signal, `varcov` included, is computed
  and committed by `galata-quant-signals` in the flows lane
  (`derive-the-signals`, `derive-the-covariance`), and the flows image holds
  no research library and no Python signals environment
  (`retire-galata-research-from-production`). `py/signals`, the Python
  calculators the signals were first written in, is a development oracle: it
  runs from a developer's environment to compare against the Rust writer
  (`galata-signals-compare`, `scripts/compare-signal-span.sh`) and to write
  the Rust tests' fixtures, which CI reads ([operations](operations.md)).

## Conviction: a signal set by hand

`conviction` is the one signal a person sets (`add-telegram-app`,
`conviction-signal`). It is a value from −1 to +1, in steps of 0.1, on one
watched instrument. It is read as any signal is, so an algo needs nothing new:

```text
GET    /v1/signals/latest?signal=conviction&horizon=static[&ticker=ETH]
GET    /v1/conviction                                       every current conviction
PUT    /v1/conviction/{venue}/{dex}/{name}  {"value": "0.6", "days": 7}
DELETE /v1/conviction/{venue}/{dex}/{name}
GET    /v1/conviction/{venue}/{dex}/{name}/history
```

- **Set by the desk and the Telegram app alone** (`desk`, `telegram`).
  - Any other client's set or remove is 403. Reading needs a token alone.
  - The instrument is named as the watchlist names it (`main` is the main
    dex) and must be watched (422).
  - The value is text, `"0.6"` or `"-1"`. Off the step or out of range is 422.
- **Each conviction has a time entered and an expiry.** It lasts 1, 7 or 30
  days from when it was entered, 7 when `days` is left out. Setting a new
  one replaces the last, from now.
- **Removed or expired, there is no conviction**, which is not conviction 0:
  a reader tells "neutral" from "nothing said". An algo reading no row for an
  instrument has no conviction on it.
- **Its rows:**
  - one per current conviction, with `measure` `score`, `model` `hand` and
    `ticker_i` the instrument's name;
  - `asof_micros` is the time entered, and `target_micros` the expiry;
  - `params` gives the venue, dex, watchlist key, the value as text, the
    expiry, the client and the login it was set for.

  No current conviction is an empty `rows`, not 404.
- **Kept on the bus**, in the `CONVICTION` bucket, one key per instrument
  with 64 changes kept. A removal is a change too, so `history` says who
  set and removed what, and when. Every change is kept in the state folder
  first, as the other buckets' are. It outlives galata-markets; the bucket
  and galata-markets' grant to write it are applied at the broker's start.
