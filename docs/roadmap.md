# Roadmap

The ordering rule is: *build first the things whose wrong answer cannot be
recovered.* A byte that was never captured is gone for good, so the record
came before everything else. The full tiered plan, with the reasoning for
each tier, is [`design/roadmap.md`](../design/roadmap.md).

## This repository

| Tier | Milestone | Status |
|---|---|---|
| 0 | **The spine**: `galata-wire` and `galata-segments` | done |
| 1 | **The record**: one venue, archive-first capture, gaps as events | done |
| 2 | **HIP-3 dex support** and the venue's universe check; the planned trading calendar was dropped after the record showed all six instruments trade around the clock | done |
| 3 | **The tape**, the bounded reader, compaction, rebuild and retention tools | done |
| 4 | **The broker**: NATS publisher/subscriber, identities and grants | done |
| 5 | **The vault**: configuration and secrets from galata-vault | done |
| 6 | **galata-tower**: the operator UI over the record | done; retired 2026-11-28 |
| 7 | **`rh-chain`**: Robinhood Chain via finalized `eth_getLogs`, with reorgs recorded as rows | done |
| 8 | **`rh-crypto`**: the signed REST poll | built; first live poll pending credentials |
| 9 | **Scheduling**: the cereyan lane, `galata-watch`, launchd services | done |
| 10 | **Publish 0.1.0** of the four crates to crates.io | done, 2026-09-29 |
| 17 | **`derive-xyz`**: options on Derive, a named set whose instruments expire and leave it, and the `option_pricing` dataset | built 2026-11-24; not deployed |

Also in progress or planned here:

- **`pace-by-the-venue-weight`** (built 2026-09-29, deployed 2026-09-29
  19:29Z with `walk_funding_days = 1300` on, no 429). The walk paces each call
  by the venue's stated weight, a 429 is a wait, and the declared widths and
  funding depth are asked after the live subscription. `Budget` is now
  `weight_per_minute`. Still open: the limiter's true shape, whether a 429
  carries `Retry-After`, and history fills on the status surface. See
  [`planning/pace-by-the-venue-weight.md`](../planning/pace-by-the-venue-weight.md).
- **`bound-the-replay`** (planned). A view of the tape *as it stood at time
  T*, so a replay host cannot see data that arrived after its simulated
  clock. galata-research's loaders do not need it: they bound on venue time
  (`as_of`, with a candle known at its close), so this waits for a replay
  host that needs what was *received* by T. See
  [`planning/bound-the-replay.md`](../planning/bound-the-replay.md).
- **Retention policy** (the operator's decision). `galata-retain` works but
  ships no default horizon.

## The Galata framework

Each later layer reads from the record kept here and never writes to it.

| Phase | Layer | Scope | Status |
|---|---|---|---|
| 1 | **Data foundation** | multi-venue capture, the archive and tape, the broker, the vault, the operator UI | built; 0.1.0 published; the operator UI (galata-tower) retired 2026-11-28 |
| 2 | **Research** | `galata-research`: candles, trades, quotes, marks, funding and gaps loaded on the clock each has, gaps marked, my margin snapshots decoded; the Deflated Sharpe Ratio and PBO by CSCV, pinned to their papers; next-bar backtests and pre-registered studies | built; 0.x |
| 3 | **Signal generation** | features and signals computed from the tape, published over the same broker, versioned and reproducible from the archive | built: `galata-signals` and the signals lane (covariance, realised volatility, jump risk, the macro state), served by galata-markets' `/v1/signals/latest` |
| 4 | **Deterministic risk controls** | exposure, limit and loss checks in plain, deterministic code, between every decision and every order; no model can override them | built: `galata-risk` measures the whole book and its limits; galata-markets checks every algo order against its record's limits |
| 5 | **Agentic strategy execution** | a fine-tuned decision model that turns signals into calibrated probabilities; execution agents size and route orders from them, within the risk limits | the runner is built (`galata-algo`), with algos written as code in a private repository; the decision model is planned |
| 6 | **Low-latency order entry** | venue order entry on the same adapter seam as capture, a paper venue before any live one, and latency budgets measured and enforced by the gate | built for Hyperliquid sub-accounts: `galata-paper` first, then `galata-exec` and its guard; latency budgets are planned |

Two rules carry across every phase:

- **Research reports; it never deploys.** A research result reaches a live
  configuration only through a person. Nothing in research gates, sizes or
  retires anything live.
- **Research comes before the trading half.** Three earlier rewrites of this
  system built trading first and deferred research, and two of them never got
  back to it. Here the harness that says whether a strategy is worth trading
  comes first.

What is still planned in these layers is design intent, not shipped code.
Each piece moves through `planning/` → `design/` → `openspec/` before it is
built. See
[`planning/README.md`](../planning/README.md).
