# Paper trading

`galata-paper` executes **hypothetical** orders against the market data
already on the bus, and publishes each paper account in the account
vocabulary, so galata-markets, and every screen that reads it, shows a paper
account the way it shows a real one (`add-paper-trading`). It holds no venue
key and sends nothing to any venue.

```text
  client --POST /v1/paper/...--> galata-markets --checks--> paper.orders.<alias>  (PAPER_ORDERS)
                                                                    |
     markets.<venue>.<ticker>.{quotes,trades,marks,funding,         v
       option_pricing,instruments,gaps}  (MARKETS)  ------> galata-paper
                                                                    |
                         accounts.paper.<alias>.<kind>  (ACCOUNTS) <+--> var/paper-tape (projection)
```

- **A paper account is one cross-venue account**, `paper/<alias>`, with cash
  in USDC, a spot balance per asset, and one net position per instrument. Its
  epochs are `paper_epoch` ledger updates: creating it starts epoch 1, and
  each reset starts the next, cancelling its orders and dropping its holdings.
- **What it trades**: Hyperliquid perpetuals (every captured dex), Derive
  options and perpetuals, and Robinhood Crypto spot. Hyperliquid spot pairs and
  Robinhood Chain have no quotes on the bus and are refused as unsupported.
- **How it fills**, stated on every fill as `fill_model`:

  | | market order | resting limit |
  |---|---|---|
  | Hyperliquid | the opposite touch, up to its size, within 5% of mid; the rest cancelled | a public trade strictly through the limit, at the limit, up to the trade's size (`trade_through`); with no trade received for a minute, as this deployment captures none since 2026-11-24, at the touch (`touch`) |
  | Derive, Robinhood Crypto | the same | the opposite touch reaching the limit, at the limit, up to the touch's size (`touch`) |

  Liquidity is shared between paper orders in the order they were accepted.
  Nothing fills from data across a gap or an undelivered span, and a market
  order with no quote in the staleness bound (10 s on Hyperliquid, 30 s
  elsewhere) is cancelled as `no_market_data`.
- **Fees** are each venue's base tier, with their sources in
  [`crates/galata-wire/src/costs.rs`](../crates/galata-wire/src/costs.rs):
  one table, which an algo also reads (`ctx.fees`), so the fee it estimates
  for an order is the fee its paper fill is charged.
  Robinhood Crypto's depend on an account tier nothing on the bus states, and
  are charged as zero.
- **Funding** is settled on each net perpetual position every hour, at the
  captured rate and mark. **An option expires** at its stated hour, settled at
  intrinsic against its underlying's index; with no index yet, it waits as
  `awaiting_settlement`.
- **A state set is sent when it changes** (`cap-bus-streams`): an account's
  open orders, positions, balances and margin are revalued at most once a
  second while a price it holds moves, and each set identical to the last one
  sent is skipped, as the ledgers skip theirs. The sets last sent are part of
  the checkpoint, so a restart numbers its outputs as they were numbered; a
  checkpoint written before the skip restores with it off until the next.
- **Margin is simulated, and says so** (`margin_model: paper-simple-v1`): a
  perpetual takes its notional over its maximum leverage, a short option the
  greater of 10% of its index and its mark per contract, a long option and
  spot are paid in cash. Maintenance is half of initial. Below it the margin
  set says `below_maintenance`, and **nothing is ever closed for it**.
- **Every order carries a strategy**: the one it was placed with, or its
  venue's name.

**What it does not model**: queue position, book depth, latency, each venue's
own margin and liquidation, Derive's averaged settlement index (the point
index is used), and Derive's continuous funding (applied hourly).

**Its record** is `var/paper/` (owner-only): each command journaled and
synced before it is applied, with the market sequence it followed, and the
whole engine checkpointed every ten minutes of market time. A restart loads
the checkpoint, replays the market window from its sequence, and puts each
journaled command back where it was, so the same fills are made again; its
outputs are numbered, and the publication cursor keeps one already
acknowledged from going twice. A restart after the window has moved on says
which sequences it could not replay. **No paper order is read before the
replay has caught up.**

**Its identity is `paper`**, password `GALATA_BROKER_PASSWORD_PAPER`. It may
publish only `accounts.paper.>`, and read the market window and the paper
order stream; it cannot place a paper order. Only galata-markets publishes
`paper.orders.>`, and no ledger may be named `paper`. A paper account is
served only to the clients granted paper reads (`controlboard`, `operator`,
`risk`, `watcher`): galata-risk reads one to measure it apart from the real
book, and the watcher reads an algo's to post its trades
(`add-algo-trade-alerts`); neither can place or cancel on it.

**As a service**, `scripts/run-service.sh paper` (and `install-services.sh
paper`), from the markets image, with `var/paper` and `var/paper-tape` mounted
and its password from the vault (`mint-service-tokens.sh paper`). The two
folders are fixed while the deployment's capture and ledger images predate the
loader that accepts a `[paper]` table; the table below is read by galata-paper
and, from this change, accepted by every tool.

```toml
[paper]                           # every key optional
root = "var/paper"
tape = "var/paper-tape"
checkpoint_secs = 600
projection_secs = 60
stale_secs = { hyperliquid = 10 }
default_stale_secs = 30
```
