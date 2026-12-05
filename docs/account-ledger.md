# The account ledger

`galata-ledger <venue>` records the operator's own accounts, as `capture`
records markets: every answer archived verbatim before anything reads it, a
missed read recorded as a gap, and **nothing computed** from what the venue
states. It reads Hyperliquid by address, with no key, and Derive with a
session key ([below](#derive-a-wallet-read-with-a-session-key)).

```text
  every snapshot_secs   per account and dex     clearinghouseState   ──▶ margin, positions
                        per account             spotClearinghouseState ──▶ balances,
                                                                         portfolio_margin, token_margin
                        per account             borrowLendUserState  ──▶ borrow_lend, lend_health
                        per account, every dex  frontendOpenOrders   ──▶ orders, ONE set per read
  every discover_secs   per master              subAccounts, userRole, userAbstraction
                        for the venue           spotMeta: names the tokens the two above refer to
  every events_secs     per account             fills, funding payments, ledger updates
                        per account             historicalOrders     ──▶ order_updates
                        per account             portfolio            ──▶ pnl_history, every window

  var/ledger/          THE RECORD, owner-only (0700): venue=/account=<alias>/kind=/date=
  var/ledger-tape/     ITS PROJECTION, owner-only: venue=/account=<alias>/kind=/rows.parquet
```

- **Under portfolio margin and unified account, the collateral is spot**: the
  margin row's account value is not the equity, and its `equity_not_held`
  says the collateral is recorded as balances. Under portfolio margin the
  venue also states its own portfolio-margin ratio and per-token ratios, which
  are recorded as stated (`portfolio_margin`, `token_margin`).
- **An account's state is read, not dated by the venue**: balances, borrowing
  and the portfolio figures carry their read's receipt as their time. A reader
  takes an account's newest rows of a kind with `ledger::project::newest`, so
  it never mixes one read's balance with another's.
- **Orders are state and events** (`add-account-vocabulary-orders`):
  - `orders` is the open orders of the newest read, every declared dex in one
    set, recorded only when every dex answered. A read that found none is a
    file of zero rows. Open orders never read are no file at all, so *nothing
    rests* and *nothing known* stay apart.
  - `order_updates` is each change of an order's status, once. Its identity is
    the order id, the status and the venue's time for the change.
  - `pnl_history` is each point of each window the venue states (`day`,
    `week`, `month`, `allTime` and their `perp` forms), once, by window and
    time.
  - Order type, trigger and status are the venue's own words, never mapped.
- **An order history is archived once** (`bound-ledger-record-read`).
  Hyperliquid's `historicalOrders` answers with the account's newest 2,000
  orders, whole, on every read. The record keeps of each answer only the
  orders the last archived answer did not state:
  - The comparison is of each order's text, byte for byte, as the venue wrote
    it. An order stated again with anything changed is archived again, so
    nothing the venue said is lost.
  - It is against the last answer archived for that account since the ledger
    started. A refused read changes nothing: the next answer is compared
    with the last one archived.
  - **The first answer after a start is archived whole**, because the ledger
    holds nothing to compare it with. Every order dropped later is therefore
    a copy of one archived earlier in the same run.
  - An answer that adds nothing is archived as `[]`. The read still counts:
    its time is on the status surface and its cadence is met. A refused read
    archives nothing and is a gap.
  - What is read back, published and projected is unchanged: each change of
    an order's status is one row, the first archived.
  - Reading the record by eye, an answer after the first of a run is the
    orders new to it, not the venue's whole window. Archived whole, one busy
    account's answers were 830 MB of text in a day (2026-12-04), of which
    0.09% was new.
  - Every other answer, and all of Derive's (its order history is asked by
    time window), is archived as it is.
- **A market is named as the venue names it**: an order's and a fill's market
  is text, so a spot pair (`@107`, `PURR/USDC`) is kept. The fold counts spot
  fills apart (`spot_fills`), since a spot trade moves no perp position.
- **Its cost is declared**: each read's weight counts against `ledger_share`
  of the venue's budget, and a configuration that cannot afford its cadences
  is refused at load. Open orders cost 20 a dex each snapshot, and the order
  and PnL history 40 an account each events pass.
- **An address never names anything**: accounts are aliases (`example`, and
  `example_s1` for a discovered sub-account) in every path, subject and log.

**Real time** (`add-realtime-account-ledger`). Each ledger also holds its
venue's account stream, one connection for every account, and publishes what
it records to the bus's `ACCOUNTS` stream:

```text
  Hyperliquid   by address: state per dex, spot state, open orders, order
                updates, fills, funding, ledger updates (a ping each 30 s)
  Derive        public/login with the session key, then each bound
                subaccount's {id}.balances, .orders, .trades
  each frame    recorded first, verbatim, under ws/<channel>
  the bus       accounts.<venue>.<alias>.<kind>, as ledger-<venue>,
                read past a cursor (var/ledger/venue=<v>/publication.json)
```

The stream keeps seven days or 1.5 GiB, whichever is less, the oldest removed
first (`cap-bus-streams`). It is a window, not the history: the ledger's
record and projection are complete, and the bus is never asked to hold more
than the broker's file store can.

- **Each event is published once**, by its identity, however often the
  venue repeats it or however it arrives, stream or REST.
- **Each state kind is published as one set**: every dex's newest rows
  together, at most one a second, and not again while it is unchanged.
  Hyperliquid pushes its state every 5 s, changed or not. An empty set is a
  message with no rows.
- **Nothing is counted until the stream acknowledges it.** A broker outage or
  a restart resumes from the cursor, in order. With no cursor yet, the stream
  begins at the record's end; history is the projection's.
- **REST is the backstop.** Every connection and reconnection reads each
  account's state and its events at once, and the cadenced reads go on.
  - A Hyperliquid order update or fill, which does not carry the whole
    order, asks for the order history at once, no sooner than 2 s after the
    last such read. It asks for the order history alone: the PnL history is
    read at the events cadence and not on a change.
  - A Derive frame asks for the wallet's snapshot at once.
- **The ledger compacts its own record** hourly: nothing else can read its
  root. A merged segment states the account its inputs stated. A partition
  whose segments state different accounts, or some none, is left unmerged
  and named in a warning each hour.
- **A start checks every segment of its venue's accounts, and restores those
  that state no account**, before it reads its record. It reads one footer a
  segment.
  - **Checked**: every segment of a declared account that states a
    fingerprint, against the address resolved now. One that states another,
    anywhere in the account's history, refuses the start: the alias was
    repointed. An account with history and no segment stating a fingerprint
    refuses it too.
  - **Restored**: a segment stating no account is rewritten under its own
    name, its rows unchanged, to state the account its directory's other
    segments state. That needs them to agree: one alias, the directory's
    own, and one fingerprint. A discovered sub-account's directory is
    restored from its own segments on the same terms.
  - **Left**: a directory whose segments state no account at all, or more
    than one, is left as it is and named in a warning. The ledger states no
    address on its own authority.
  - **Stated**: `unlabelled_segments` on the status surface is the number of
    segments left stating no account, zero included. A payload read back
    from one is addressed to nobody: a transfer in it is read with the wrong
    side or none, so while the figure is above zero the fold's cash after a
    start may be wrong until the venue states those transfers again.
  - A start with nothing to restore rewrites nothing. The first start on a
    record compacted before 2026-12-05 rewrites every merged segment once.
- **Its stream is on the status surface**, per account: `stream_connected`,
  `stream_connected_micros`, `stream_frame_micros`, `stream_down_micros`. The
  health judge warns `stream-down` once it has been down a minute.
- **Its identity is `ledger-<venue>`**, password
  `GALATA_BROKER_PASSWORD_LEDGER_<VENUE>`. It may publish only
  `accounts.<venue>.>` and hear only its own inbox. A `[broker]` that refuses
  it stops the ledger; one that does not answer is published to once it does.

## Derive: a wallet, read with a session key

Built with `--features derive-xyz`. An account with `venue = "derive-xyz"`
names the Derive wallet and the session key that signs its reads, and no
dexes:

```toml
[ledger.account.example_derive]
venue = "derive-xyz"
# The Derive wallet the key is registered to. NOT the address the owner signs
# in with: a request naming that one is refused by Derive's gateway with a bare
# 403. `public/get_wallets_from_session_key` names it from the key's address.
address_var = "GALATA_LEDGER_DERIVE_WALLET"
session_key_var = "GALATA_LEDGER_DERIVE_SESSION_KEY"
# Days before the key expires from which the status warns. 14 when absent.
session_key_warn_days = 14
```

```text
  boot, and every discover_secs   public/get_wallets_from_session_key  the key is the wallet's, or nothing is signed
                                  private/session_keys                 its scopes and expiry
                                  private/get_subaccounts              subaccounts, bound to example_derive_s1, example_derive_s2, …
  every snapshot_secs             private/get_all_portfolios           ──▶ margin_state, position_state, collateral,
                                  ONE request per wallet                   orders, per subaccount
  every events_secs               private/get_order_history            ──▶ order_updates
                                  private/get_trade_history            ──▶ fills
                                  private/get_funding_history          ──▶ funding_payments
                                  private/get_subaccount_value_history ──▶ pnl_history, window "3600"
                                  each wallet-wide, a whole window
```

- **The key.** Make one with `scripts/make-derive-session-key.sh`, which hands
  its private half straight to the vault and prints the public address; or
  make it in Derive's interface and enter the private half at `gv set`'s
  hidden prompt. Register the address on the wallet with the owner's
  subaccounts, an expiry, and no scope beyond trading.
- **What the key may hold**: protocol scopes under `trade`, and the off-chain
  `account_info` and `block_trade`. One key serves the ledger and the owner's
  trading (`add-derive-account-ledger`, design D4); the ledger itself places,
  amends and cancels no order. It refuses to start, or stops at the next
  discovery, naming the reason, when the key holds anything else
  (`withdraw`, `transfer:…`, `liquidate`, `set_session_key`, `vault:…`,
  `admin`, or a scope Derive adds later), is registered to another wallet,
  is not listed, has expired, or could not be checked.
- **Its expiry is on the status surface** (`key_expires_micros`), with a
  `key_warning` once fewer than `session_key_warn_days` remain. Renew the key
  before then.
- **The margins are net**: a subaccount's `margin_state` initial and
  maintenance margin are what is left over the requirement, positive being
  headroom; a position's and a collateral's are each one's contribution
  (measured 2026-11-27, `design/measured.md`).
- **A subaccount's identifier never names anything**: it stays inside the
  archived answers, and the subaccount is `example_derive_s1` in every path and status.
  The wallet's answer is recorded under the wallet, and projected under each
  subaccount.
- **A subaccount's label is its name**: each snapshot gives each bound
  subaccount's label as the owner set it on derive.xyz, recorded as a rename
  of its binding when it changes and projected as its `accounts` dataset,
  which galata-markets serves as the account's `name`. The alias `example_derive_s1`
  never changes with it. Discovery's listing carries no labels, and keeps the
  name a snapshot gave.
- **Its history is read a whole window at a time**: every page of the window,
  recorded under the wallet only when every page answered. A window with a
  missing page is a gap for each subaccount.
  - Trades, funding and value points are read from the newest the record
    holds, so a missed window is read again by the next.
  - Orders reach back 30 days every time, since Derive states an order once,
    at its latest status, and it changes after it appears. A change superseded
    between two reads is not seen.
  - The value history is asked hourly, and its points are each subaccount's
    value and margins as stated. Derive states no PnL, and none is computed.
- **Its cost**: Derive allows 300 reads a minute per wallet, shared with the
  owner's own use. A rate refusal's stated wait holds the venue, and a
  snapshot due inside it is a throttled gap. The four history windows cost a
  read each, a page each as measured.
