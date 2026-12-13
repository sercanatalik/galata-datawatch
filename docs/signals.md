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
