# Real orders

## Real algo orders

An algo whose record names a real account (`add-hyperliquid-algo-execution`)
places through these routes, and only on its own record's account, while
enabled; every other client is refused (403). A command that passes is
published to `exec.orders.<venue>.<alias>`, which only galata-exec reads,
and answered `202` once the broker stored it; what became of it arrives on
the strategy window (`strategies.<venue>.<alias>.<strategy>.>`).

```text
POST   /v1/exec/{venue}/{alias}/orders                     {client_order_id, ticker, dex?, side, size, price,
                                                            time_in_force? (gtc|ioc|alo), reduce_only?}
PATCH  /v1/exec/{venue}/{alias}/orders/{client_order_id}   {price, size}
DELETE /v1/exec/{venue}/{alias}/orders/{client_order_id}
DELETE /v1/exec/{venue}/{alias}/orders                     every open order of its strategy
POST   /v1/exec/{venue}/{alias}/halt | resume              operator
```

- **The client id is derived**: the runner's `<name>-<run>-<seq>` and the
  algo's number make the venue's `cloid` (`galata_wire::algo_id`).
- **Checked before it is published, and again by galata-exec before it is
  signed** (`galata_wire::exec::checks`): the record's three limits;
  reduce-only against the strategy's own position, never sent to the venue;
  no order crossing another strategy's resting order on the account (post-only
  excepted); and no new order on a coin whose strategies do not sum to the
  venue's position, while the ledger's stream is down or its fills lost,
  before galata-exec has rebuilt the window, or while galata-exec's heartbeat
  is stale. Cancels pass all of these. A refusal is `409`, naming the check.
- **A halt** cancels every open order on the account and takes nothing but
  cancels until resumed; it survives restarts. **Disabling** an algo on a real
  account cancels its strategy's orders through galata-exec.

## galata-exec: real orders on a sub-account

galata-exec is **the one process that holds a venue trading key**
(`add-hyperliquid-algo-execution`). It reads only `exec.orders.<venue>.<alias>`,
which galata-markets alone publishes, and signs only orders, amendments,
cancels and the venue's cancel deadline, naming a sub-account
(`vaultAddress`): it cannot move funds or change leverage, and it acts on the
master only where the configuration declares the master a shared account
([below](#shared-accounts-an-account-the-owner-also-trades-by-hand)).
Its guard, `galata-exec-guard`, signs with an API wallet of its own and only
cancels: while galata-exec's heartbeat is more than `heartbeat_stale_secs`
old, it cancels every open order on the algo accounts.

**A read of galata-exec's report that fails is not a stale heartbeat**
(`guard-keeps-last-heartbeat`). galata-exec replaces its report by a rename
every 5 s, and read from the guard's container the file is missing for about
200 ms at each replacement. The guard keeps the last heartbeat it read and
judges that one when a read fails: it is a time, so it still goes stale
exactly when galata-exec's own last write does. Until 2026-12-17 one such read
cancelled every algo order at once, four times in 16 hours with galata-exec
healthy. The guard's report counts these reads in `heartbeat_reads_failed`,
since its start. Both guards, Hyperliquid and Derive, read the same way.

```text
algo runners --> galata-markets (checks) --exec.orders--> galata-exec (checks again, signs)
                                                              |  vaultAddress = the sub-account
ledger's account window --> galata-exec --strategies.<v>.<a>.<s>.*--> runners, galata-markets
galata-exec-guard: heartbeat stale --> cancel every open order on the sub-account
```

**Setting it up, once** (on the venue, with the master's own key):

1. A sub-account of the master the ledger declares. The ledger binds it at its
   next discovery as `<master>_s<n>`; nothing is configured by address.
   It is meant for algos; a position held on it by hand is adopted as the
   hand's and trades beside them ([below](#a-position-held-by-hand-on-an-algo-account)).
2. Two API wallets approved by the master, one for galata-exec and one for
   the guard, each used by nothing else (nonces are per signer), each valid
   up to 180 days. Each key into the vault, typed:
   `gv set GALATA_EXEC_HL_AGENT_KEY --env galata-datawatch/mainnet`, and the
   guard's likewise.
3. Fund the sub-account by hand. galata-exec never moves funds. A unified
   account holds its USDC as a spot balance; galata-exec reads margin there.

**Configuration**, in the machine's overlay only:

```toml
[exec.hyperliquid]
network = "mainnet"
allow_mainnet = true           # mainnet is refused without it
master = "example"             # the ledger's declared master
accounts = ["example_s1"]      # sub-accounts alone; never the master
agent_key_var = "GALATA_EXEC_HL_AGENT_KEY"
guard_key_var = "GALATA_EXEC_GUARD_HL_AGENT_KEY"
exec_share = 0.25              # capture's walk_share + ledger_share + this <= 1
# agent_key_warn_days = 14, heartbeat_stale_secs = 20, action_cap_share = 0.9
# adopt_after_ms = 60000       # 0 never adopts; otherwise 10000..=3600000
```

Then the two lines in `var/containers.conf`, their tokens
(`scripts/mint-service-tokens.sh exec-hyperliquid exec-guard-hyperliquid`),
and `scripts/install-services.sh exec:hyperliquid exec-guard:hyperliquid`.

**At each start** galata-exec refuses, naming why, an unbound or vanished
sub-account, the master, an API wallet the master has not approved or that
has expired, and mainnet without its switch. It then cancels every order an
earlier run left, rebuilds each strategy's window from the venue's own fill
history (an account past the 10,000 fills the venue keeps is left unbuilt and
takes no new order), and asks for the venue's cancel deadline: refused until
the sub-account has traded $1M (`design/measured.md`, 2026-12-02), and set,
renewed every 20 s, from when the venue accepts it.

**What protects resting orders when it stops**: its start cancel, the guard,
and the venue deadline once allowed. **A Mac that is off is covered by none**
until the venue deadline is in place: cancel from the venue's own interface,
and keep per-algo limits small until then.

**A command that waited adds no order** (`drop-stale-exec-commands`). A
placement or an amendment galata-exec takes more than 30 s after
galata-markets received it is refused before anything is signed, by `exec`,
with how long it waited as the reason on the strategy's refusals. A cancel is
sent however old it is. And a command is acknowledged to the stream as it is
taken, before the venue is asked: it is sent at most once, and a queue being
worked off is not handed over again meanwhile. So a queue that built up while
galata-exec was down is worked off at its next start with no order placed,
and one taken just as galata-exec stopped is lost: its sender sees no
acknowledgement and treats the order as stuck. Both hold on Derive too.
Before this, on 2026-12-12, a queue of a disabled algo's commands was sent
when galata-exec started, one placement rested on the real account until the
guard cancelled it, and galata-exec ended each run within minutes with "the
order stream ended: missed idle heartbeat".

**Nothing from before a start is sent** (`skip-commands-before-start`). On
an algo account galata-exec does not execute a command galata-markets
received before this start began: its start cancel removed every order
there, so a cancel or a cancel-all from before it is answered as already
done, asking the venue nothing, and a placement or an amendment from before
it is refused by `exec`, saying so. A queue left by a run that fell behind is
then worked off in seconds. A shared account's commands from before a start
are executed as ever, since its start cancel leaves the owner's orders.
On Hyperliquid; Derive's loop is unchanged. On 2026-12-12 such a queue, some
tens of thousands of commands, was being executed at about 120 a minute.

**A turn that held the loop does not end it** (`keep-exec-up`). galata-exec
meters its venue requests to `exec_share` of the venue's budget, and a
request that does not fit waits, inside the loop, for up to a minute. The
order reader reports a missed heartbeat whenever it is not polled for 30 s,
and until 2026-12-12 that ended galata-exec: it started again, spent its
budget on the start's reads, waited, and ended a minute later, for hours,
with "the order stream ended: missed idle heartbeat". Now a heartbeat missed
after a turn of 20 s or more is put down to the loop and the reader goes on;
three missed within 150 s with the loop free still end galata-exec, so a
reader the broker has left is made again. A held turn is logged with how
long it took. **While a turn holds the loop nothing else runs**: no heartbeat
is written, so the guard cancels the algos' orders once it is 20 s stale, and
a halt waits. Placements that waited through it are refused as above.

**A spent budget refuses, it does not hold the loop**
(`bound-exec-venue-waits`). Once galata-exec is taking orders, a request that
would wait more than 2 s for `exec_share` fails at once with "the venue
budget is spent": a placement is refused by `venue` with that reason within
seconds, where before it waited up to a minute with the whole loop. Three
tenths of the share is kept for what removes risk (a cancel, the cancel
deadline, and the read of open orders a cancel-all or a halt needs); every
other request, a placement included, fits in the other seven. Requests before
it takes orders (the start checks, the start cancel, the window rebuild) wait
as before. The report's `budget_refused` counts them since the start: more
than a few means `exec_share` is too small for what the algos send.
galata-exec's loop and its commands now meter against one budget; before,
each had the whole share.

**A slow venue does not hold the loop for long** (`bound-exec-routine-reads`).
A routine read is one galata-exec makes on its own timer, not for a command:
on Derive each account's open orders, the key check and the MMP read; on
Hyperliquid the minute's margins, protective-order and shared-account reads,
the asks again about a fill's owner, and the daily wallet check. Each is
given 4 s (`round::READ_DEADLINE`), and the reads of one round 8 s together
(`round::ROUND_LIMIT`). A read the venue has not answered by then is
abandoned: it is logged with the read and the account ("a routine read was
abandoned"), and what it would have changed stays as last read, so no order
is taken for gone. The first read of a round that fails or is abandoned ends
the round. The next round starts with the accounts it did not ask, or, if it
asked them all, with the first that got no answer. Each round ends with a
heartbeat. A command's own requests (place, amend, cancel, a cancel-all, a
halt, the start cancel, the deadline's renewal) keep the HTTP client's 10 s.
Before this, on 2026-12-19, Derive failing its open-orders reads held the
loop for 20 s and 26 s, and the guard cancelled for a stale heartbeat. The
report's `routine_reads_abandoned` counts the reads abandoned since the
start, and `last_routine_read_abandoned_ms` says when the last was. A count
that keeps rising means the venue is slow to answer, not that galata-exec
is stuck.

**The guard** asks the venue only while galata-exec's heartbeat is stale. Its
share is one read of the open orders on every declared dex of every account,
half as much again, a minute (0.1 for two accounts on two dexes; it was a
fixed 0.02, three minutes to look over those once), and it is not in the sum
the configuration checks: leave it room. It reads first the dexes galata-exec
last reported open orders on (`open_dexes` in the report), and a dex it
cannot read does not keep an algo account's orders on the others from being
cancelled.

**A queue of cancel-alls costs one read.** A strategy's cancel-all reads the
open orders on every declared dex, 20 of the budget each. One received before
the strategy's last cancel-all began, with nothing placed or amended for it
since, is answered as already done and asks the venue nothing.

**The log is at `info`** unless `RUST_LOG` says otherwise, for galata-exec
and its guard: refusals, start lines and held turns are written. Before, with
`RUST_LOG` unset, errors alone were.

**Halting and rolling back**: `POST /v1/exec/hyperliquid/<alias>/halt`
(operator) cancels every algo order on the account and takes nothing new but
cancels, across restarts, until `/resume`. To roll back: halt, disable the
algos, uninstall `exec:hyperliquid` (the guard cancels anything left), and
move the algos' records back to paper. Nothing in the ledger, the strategy
drill-down or paper trading depends on galata-exec running.

**Stopping galata-exec is `scripts/install-services.sh --uninstall
exec:hyperliquid`, never `launchctl bootout` alone.** Unloading an agent does
not stop its container: on 2026-12-03 a booted-out galata-exec went on
running, and holding its key, until its container was stopped by hand.
`--uninstall` stops the container with the agent; `--status` lists any
container still running under a service's name with no agent (TWIN).

**Small size first.** A new algo on a real account starts with limits sized to
lose little, and post-only orders, until a week of clean reconciliation,
no mismatched coin and no hand fill, says the account is what galata says it is.

### A position held by hand on an algo account

galata-exec reconciles each coin: the strategies' positions must sum to what
the venue states. What the venue holds beyond them is **the hand's position**
(`adopt-hand-positions-on-algo-accounts`), and no fault:

- **A hand fill the venue states** moves the hand's position at once. The
  coin is never mismatched, and the fill is still reported as no algo's.
- **A difference no fill states** (a position from before `books_from_ms`, or
  a fill not yet read) is `mismatched` once it has lasted 5 s, and new algo
  orders on that coin are refused. After `adopt_after_ms` (60 s unless set)
  it is **adopted**: the hand's position takes the difference, the coin is
  matched, and algo orders on it are taken again.
- **No order is sent, and nothing is stored.** After a restart the same
  difference is mismatched for the grace and adopted again.
- **A fill read late** goes to its strategy; the coin is mismatched for the
  grace, and the hand's position is adopted back to what it was.
- **The algos are untouched.** No strategy's position includes the hand's.
  An algo's reduce-only order is measured against its own position, so it
  cannot close the hand's. Its `instrument_usd` and `gross_usd` count its
  own positions alone: the account can hold more in a coin than one algo's
  limit, by what the hand holds.
- **It is stated, not alarmed.** galata-exec's report names, per account, the
  coins the hand holds (`hand`) and each adoption since it started
  (`adoptions`: coin and time), never a size. Health lists
  `exec:<venue>/adopted/<alias>/<coin>` while the hand holds the coin, and
  the service still reads `well`. galata-watcher says a new one once.
- `adopt_after_ms = 0` turns it off: a hand position then mismatches its
  coin, and stops new algo orders on it, for as long as it stands.

Nothing is adopted on a shared account, whose position is recorded at start.

### A coin one algo trades follows the venue

On an algo account, a coin in the scope of **exactly one** algo recorded on
that account is that algo's (`resync-algo-to-venue`), whether the algo is
enabled, disabled or paused. Its strategy's position is then the venue's:

```text
   a hand order fills in the coin        --> the algo's fill, at its price
   the venue differs for adopt_after_ms  --> the algo's position becomes the
                                             venue's, size and entry
   the algo's scope takes in a coin the
   hand holds                            --> the algo takes what the hand held
```

- **Each of these is a resync.** No order is sent and none is cancelled. The
  algo's next position set names the coin and when it was resynced
  (`resynced`), and its runner hands the algo a reset for that coin
  ([galata-algo](../crates/galata-algo/README.md)), so it can drop what a new size alone does not
  correct: levels, entries, orders sized for the old position.
- **The hand holds nothing in such a coin.** A position closed, opened or
  changed by hand there is the algo's from then on, with its PnL.
  galata-markets' drill-down attributes it the same way. A position meant to
  be held by hand belongs in a coin no algo trades, or on another account.
- **A coin in two algos' scopes, or in none, is as before:** the hand takes
  the fill, and the difference is adopted as the hand's.
- **A fill of an order not yet known** is counted with the owning algo at
  once. It is a resync only once the venue says it was a hand order, or has
  not answered for ten minutes; where the order turns out to be the algo's
  own, it is none.
- **A rebuild states no resync.** At a start the history is folded by the
  same rule and the algos start from positions as they stand.
- **It is stated.** The report lists each resync since the start
  (`resyncs`: algo, coin, time, and `fill` or `adoption`), never a size or a
  price, and each is logged as a warning. Health lists the newest resync of
  each algo's coin as `exec:<venue>/resynced/<alias>/<coin>/<time in ms>`,
  of kind `resynced` (`alert-on-algo-resync`): it is no fault, the service
  still reads `well`, and it stands while the report lists it and for a day
  at most. Several fills of one hand order are one statement; a later hand
  trade is a new one. galata-watcher says each once, among the algos'
  messages.
- `adopt_after_ms = 0` turns the adoption off, as it does for the hand's. A
  hand fill in an owned coin is still the algo's.

### Whose a fill is, and a fill not yet known

The account's stream states a fill by the venue's order id alone, with no
client id. galata-exec tells whose it is, in this order
(`reattribute-unanswered-algo-fills`):

```text
  the order is known: placed by galata-exec (the venue's answer to every
  placement names its id, resting or filled at once), or seen in an
  order update or an order set                           --> its strategy
  not known: the venue is asked once (orderStatus, 2 s)
      it names an algo's client id                        --> its strategy
      it states the order with no client id               --> no algo's
      it does not answer, or does not know the order yet  --> undetermined
```

- **An undetermined fill is held with the hand's position**, so the coin is
  not mismatched and no algo's order is refused for it. It is not reported
  as no algo's. The report lists its coin and time under `undetermined`,
  never a size.
- **The venue is asked again**: 2 s after the fill, then after twice as long
  each time, 30 s at most, four orders at a tick. Each ask and its outcome
  is logged with the order id. After 10 minutes of silence the fill is
  reported as no algo's.
- **Once its order is learnt to be an algo's**, by the venue's answer, an
  order update or an order set, the fill **moves to that algo**: it leaves
  the hand's position at its own price, the strategy takes it, and the fill
  and the strategy's positions are published to it, once. This holds for a
  fill already called no algo's too. No order is sent. The hand's size is
  what it was; its average entry, which is stated nowhere, is not restored.
- **The algo hears the fill late.** Its order may have ended for it by then;
  its published positions carry the size either way.
- **Health** says nothing of an undetermined fill for its first minute, then
  lists `exec:<venue>/undetermined-fill/<alias>/<coin>` as a warning until
  it settles. While it stands the coin is also listed as held by the hand.
- With `adopt_after_ms = 0` the hand's position is in no sum, so an
  undetermined fill mismatches its coin as a no-algo fill does.
- A tick of asks can hold the loop for 8 s (four asks of 2 s). Keep
  `heartbeat_stale_secs` above that; the default is 20.

Until 2026-12-09 the one ask's failure read as "a hand order" and nothing
asked again: on 2026-12-08 an algo's order that filled at once was kept from
it, the algo placed it again, and the account held twice what the algo knew.

**A restart reads every fill's client id from the venue's history.** A fill
booked as no algo's before the restart is its algo's after it, so the
position an algo is told it holds can change at a restart. Compare each
algo's positions with galata-markets' strategy view before restarting.

## Shared accounts: an account the owner also trades by hand

An account under `accounts` is an **algo account**: galata-exec owns every
order on it, and cancels them all. An account under `shared`
(`add-exec-shared-accounts`) is one the owner also trades by hand, from the
venue's interface or the desk: the master, or one of its sub-accounts.
galata-exec places there only what a **client** galata-markets grants real
orders asks for, and touches no order it did not place, unless the owner's
client names it by the venue's id ([below](#the-owners-clients-act-on-any-order-no-algo-placed)).

```text
client (mcp) --> galata-markets (checks) --exec.orders--> galata-exec (checks again, signs)
                                                              |  the master: no vaultAddress
                                                              |  a shared sub-account: its vaultAddress
ledger's account window --> galata-exec --strategies.<v>.<a>.client-<name>.*--> galata-markets
```

**Configuration**, in the machine's overlay only. The limits are the owner's,
stated there and nowhere else:

```toml
[exec.hyperliquid]
network = "mainnet"
allow_mainnet = true
master = "example"
accounts = ["example_s1"]      # algo accounts: sub-accounts alone
shared = ["example"]           # the master, or a sub-account; never one of `accounts`
agent_key_var = "GALATA_EXEC_HL_AGENT_KEY"
guard_key_var = "GALATA_EXEC_GUARD_HL_AGENT_KEY"
exec_share = 0.25

[exec.hyperliquid.clients.mcp]
accounts = ["example"]         # shared accounts alone
order_usd = "<USD>"            # the most one order may be worth
instrument_usd = "<USD>"       # the most the position in one instrument may be worth
price_band_pct = 5             # how far past the mid a price may be, in percent
orders_per_minute = 10         # placements and amendments; a cancel is never counted
twap_usd = "<USD>"             # the most one TWAP may be worth at the mid; left out, no TWAP
```

No new key or wallet is needed: the API wallets the master approved sign for
the master as they do for its sub-accounts, by naming no vault (measured on
mainnet, 2026-12-04, `design/measured.md`). galata-exec, its guard and
galata-markets all read these tables at start, so a change needs all three
restarted. A start is refused, naming it, for the master under `accounts`, an
alias in both lists, a client named for an account that is not shared, and a
limit that is not a decimal amount. A client with no limit stated places
nothing, and still cancels. With no `shared` key, every account is an algo
account and nothing here applies.

**Who places there.** Only a client the table names for the account, through
galata-markets. No algo: an algo's record naming a shared account is refused,
and so is a command for one. Each client order names a strategy, so its fills
are attributed in the drill-down as a desk order's are.

**What is checked**, by galata-markets before a command is published and by
galata-exec again before it is signed (`galata_wire::exec::checks`):

- `order_usd`: size times price.
- `instrument_usd`: the **account's** position after the order, counting the
  client's own resting orders on the same side. An order that leaves the
  position smaller always passes it.
- Reduce-only: only opposite the account's position, and for no more than it.
  It is sent with the venue's own reduce-only flag, and is held to neither
  limit, so a position larger than the limits can always be closed.
- No new order while the account is halted, galata-exec's heartbeat is stale,
  the ledger's stream of the account is down, the account's position has
  not been recorded since galata-exec started, or the coin is mismatched.
  Cancels pass all of these. **How far back the ledger's fills reach is not
  asked here**, as it is of an algo account: a master traded by hand for
  years reads `lost` for good, since the venue no longer serves fills as old
  as its positions, and nothing here is rebuilt from history. A fill missed
  after galata-exec started mismatches its coin instead.

The price band and the rate are galata-markets' alone. The routes, each
refusal and the reads are in
[galata-markets](galata-markets.md#real-orders-by-hand-a-client-on-a-shared-account).

**What is and is not cancelled.** galata-exec tells its own orders by their
client id: an algo's mark with a number an algo holds, or a client's mark with
a client's number (`galata_wire::client_id`). On a shared account that is all
it selects on:

| | algo account | shared account |
|---|---|---|
| start cancel | every open order | galata's orders, except protective ones; a hand limit or stop still rests |
| guard, on a stale heartbeat | every open order | client orders, except protective ones; a hand limit or stop still rests |
| halt | every open order | galata's orders, except protective ones; a hand limit or stop still rests |
| venue cancel deadline | asked and renewed | **never asked** |
| a client's cancel-all | (none) | that client's orders alone, its protective ones only when it asks for them, and its running TWAPs |
| a running TWAP galata started | (none) | start: left running; guard and halt: cancelled; one started by hand: left |

galata-exec waits at start only for the orders it was to cancel, so hand orders
and protective orders resting on the account do not hold it back.

**A client's take-profit or stop-loss outlives all three** (`protective-orders`).
A client places one on a position the account holds, or carries one or both
on an entry; galata-exec signs each as a reduce-only trigger that closes at
market. Such an order can only shrink a position, so leaving it while nobody
watches adds no risk, and cancelling it would strip the protection exactly
when galata-exec is down. What is protective is decided each time from the
venue's own listing (`frontendOpenOrders`, asked once per dex, at the weight
of the plain listing), never from anything galata stored:

```text
protective  =  the client id bears a client's mark
               AND the venue lists the order as a trigger
               AND the venue lists it as reduce-only
```

galata-exec and its guard ask one function (`galata_exec::exec::protective`).
An order with a client's mark whose row does not state both flags is **not**
protective: it is cancelled with the limit orders, and the read is reported as
incomplete. No order on an algo account is protective, and none bearing an
algo's mark. A protective order is cancelled only by the client that placed
it, by the venue (when it fires, or when the position closes elsewhere), or
from the venue's own interface. A halt refuses a new trigger and an amendment
of one, and still takes its cancel.

The report states, per shared account, `protective`: `count`, `read_ms` and
`every_kind_read`, as last read from the venue: at start, at each cancel
galata-exec makes there, and every five minutes. The guard's report
(`exec-guard-<venue>.json`) states the same for what it left resting, read
while galata-exec was stopped. Neither states a size or a price.

**Rolling back to an image from before this** cancels them: an earlier
galata-exec's start cancel takes every order bearing a galata mark, a stop
included. Cancel or note the resting triggers first.

**A client's TWAP order** (`twap-orders`) is the venue's own: one signed
action, after which the venue places each slice, and nothing on galata's side
needs to stay up for it to finish. galata-exec signs it (never with
randomised slices), keeps the venue's TWAP id, and writes a record of it to
the `EXEC_TWAPS` bucket: TWAP id, client, client id, strategy, venue and
account, **no size and no price**. A slice's fill bears no client id; it is
the client's by its TWAP id. A TWAP ends when the client cancels it, when its
slices have filled it, or once its length and two minutes have passed.

- **A restart leaves it running.** No order listing shows a TWAP, so the
  start cancel never touches one. galata-exec takes each running one back:
  the record says it is galata's, its placement on the order stream gives its
  size and length (kept seven days, longer than a TWAP runs), and the
  venue's `userTwapSliceFills` what has filled, each fill counted once.
- **A halt cancels galata's running TWAPs** on the account, by the venue's
  TWAP cancel, and refuses new ones. One started on the venue's own site runs
  on.
- **The guard cancels them too**, while galata-exec's heartbeat is stale. It
  reads the records from the bus as its own identity, `exec-guard`, which
  may read that bucket and nothing else; its password,
  `GALATA_BROKER_PASSWORD_EXEC_GUARD`, is among its secrets on Hyperliquid.
  It stops each TWAP recorded within the longest length a TWAP can have, once.
  **When the records cannot be read**, the guard says so in its report and
  cancels none: until a read of the venue's running TWAPs is known (task 1.1
  of the change), nothing finds them, and a TWAP galata started may still be
  running. Its limit orders are cancelled as ever.
- The guard's report states `last_twaps_cancelled`, when and how many.

**Rolling back to an image from before TWAPs**: cancel galata's running
TWAPs first (a halt and a resume of each shared account does it). An earlier
galata-exec and guard do not see them, and they would run on unwatched.

**There is no dead-man's switch on a shared account.** The venue's deadline
cancels every order on an account, the owner's stops among them, so it is
never asked for there; the report states `deadline_unused` with the reason.
While this machine runs, the start cancel and the guard still cover a stopped
galata-exec. **A Mac that is off is covered by nothing**: a client order
resting then stays until it is cancelled from the venue's own interface. A
client that wants no order left behind places orders that fill at once or not
at all (`ioc`).

**The halt is the switch.** `POST /v1/exec/hyperliquid/<alias>/halt`
(operator) cancels galata's orders on the account, leaves the owner's, and
takes nothing new but cancels, across restarts, until `/resume`. The limits
are read at start and a wrong one needs a restart to correct; a halt stops the
client's orders at once.

**The account's position is recorded at start, not rebuilt.** Most fills on
such an account are the owner's own, so there is no history to attribute and
the venue's 10,000-fill limit and `books_from_ms` do not apply. At start
galata-exec records the venue's position in each coin; from then on it
expects that position plus every fill the ledger states, whoever placed it.
A position opened by hand, or a hand fill the ledger stated, is no mismatch. A
move with no fill stated for it mismatches that coin, and stops new client
orders on it, until the fill arrives. Restarting records the position anew.
If the venue cannot be asked at start, the account takes no order until it
can, and the report says why (`window_unbuilt`).

**What became of a client's order** is published under a name reserved for the
client, never under the strategy the order names, and galata-markets answers
the client's reads from there:

```text
strategies.<venue>.<alias>.client-<name>.order_updates   galata-exec's word, then the venue's
                                        .fills           the client's fills alone
                                        .open_orders     its complete set, as the ledger states it
                                        .refusals        by exec (before signing) or by venue
```

`client-<name>` is refused as a strategy's name. galata-exec's report
(`exec-<venue>.json`) states each account's `kind`, `algo` or `shared`, and as
before no size, price, cash amount or address: a refusal's reason, which may
name a limit, is on the refusals subject and in the log.

**Bringing it up**, in this order:

1. Deploy galata-markets and galata-exec from one image, with no `shared` key.
   The algo accounts trade as before and the report states each as `algo`.
2. Add `shared` and the client's table to the overlay, with small limits, and
   restart galata-exec, its guard and galata-markets. The report states the
   account as `shared`, with `deadline_unused` and `window_rebuilt`, and the
   orders resting on it by hand are still there.
3. Place and cancel one client order through galata-markets.

**Rolling back**: halt the shared account, which cancels galata's orders
there; remove `shared` and the client's table; restart the three. galata-exec
and its guard then resolve no address for the master and send nothing for it.

### The owner's clients act on any order no algo placed

`amend_oid` and `cancel_oid` (`add-telegram-app`, design D7) name an order on
a shared account by **the venue's id** rather than galata's client id, so the
desk and the Telegram app can move or cancel an order placed by another
client or on the venue directly. They are written under schema `4`
(`SCHEMA_OWNER`), which a galata-exec from before them refuses: deploy
galata-markets and galata-exec together.

- **Only from `desk` or `telegram`**, on a shared account the configuration
  names for it. From any other client, or an algo, it is refused unsigned.
- **The order is read from the venue again** (`frontendOpenOrders`, every
  dex) before it is signed: one no longer open, on another coin, or bearing
  an algo's mark is refused unsigned.
- **An amendment** is signed as `batchModify` by the venue's id, keeping the
  order's own client id; it is refused while the account is halted and holds
  to the client's limits, as a client's own amendment does. **A cancel** is
  signed as `cancel` by the venue's id, and is taken while halted.
- Derive has no shared account, and refuses both.

## galata-exec on Derive

galata-exec trades Derive's options and perpetuals on the same routes and
checks as Hyperliquid (`add-derive-algo-execution`), for subaccounts of the
wallet the ledger declares. What differs is the key, the venue's own
kill-switch (MMP), the request budget and how long an order lives.

```text
algo runners --> galata-markets (checks) --exec.orders--> galata-exec (checks again, signs)
                                                              |  a trade-module order, mmp: true,
                                                              |  its signature living order_lifetime_secs
galata-exec: renews an order the algo keeps, by replace, at two-thirds of its life
galata-exec-guard: heartbeat stale --> cancel_all on each subaccount (signs nothing)
```

**The keys.** galata-exec and its guard each hold a **session key of their
own**, and neither is the ledger's.

- **Registration.** The owner registers each key on the wallet, with the
  wallet:
  - the protocol scope `trade:orderbook:all`, and no off-chain scope;
  - exactly the subaccounts `accounts` declares;
  - an expiry.
- **Making a key.** Each is made as the ledger's is: its private half goes
  straight into the vault, and only its address is printed:
  `scripts/make-derive-session-key.sh GALATA_EXEC_DERIVE_SESSION_KEY`, and the
  guard's likewise.
- **The ledger's key cannot serve.** It spans every subaccount, so it is
  refused.
- **Not `trade:all`.** galata-exec must never be able to loosen its own
  kill-switch, and `trade:all` could reset MMP.
- **Checks.** galata-exec checks its key at start and every `key_check_secs`:
  the scopes, the subaccounts and the expiry. A key that fails takes no new
  order, and cancels still pass. The guard checks its own key the same way.
- **The guard signs nothing.** Its binary does not link the order encoder
  (`scripts/check-encoder-reach.sh`). It cancels with `cancel_all`, an
  authenticated request.
- **Containers.** Each key's token reaches its own container alone, and the
  configuration refuses one variable named for both.

**The owner's MMP settings.** Every order galata-exec sends is an MMP order.
The owner sets MMP on Derive's interface, per subaccount and per currency each
algo trades: an amount limit and a delta limit over an interval. When a limit
is passed, the venue freezes that currency's MMP orders.

- **No limit set.** galata-exec does not start while a traded currency has no
  limit set. The refusal names the alias and the currency.
- **Frozen.** While a currency is frozen, galata-exec takes no new order in
  it. Cancels still pass.
- **Unfreezing needs a person.** galata-exec never sets, resets or unfreezes
  MMP.
- **Not proven to trip.** A taker fill was measured not to count toward MMP
  (`design/measured.md`, 2026-12-09). galata's own net-delta and greek limits
  are the cap that does not rest on the venue.

**The shares.** Derive's rate limits are the wallet's, shared by every key on
it.

- **The non-matching budget.** It is split between the ledger's
  `ledger_share`, the margin advice's `[margin] derive_share` (0.2 where not
  set) and galata-exec's `exec_share`. The three sum to at most 1, and more is
  refused at start.
- **The matching budget** covers orders, replacements and cancels.
  galata-exec takes `matching_share` of it, and the rest is left to the owner
  trading by hand.
- **The order of sending.** Cancels go first, then renewals, then new orders.
  A renewal or a new order that would wait longer than `max_wait_secs` for
  budget is refused as rate-limited rather than sent late. A cancel waits as
  long as it must.

**The lifetime.** Derive has no cancel deadline that suits galata. Instead,
each order's signature expires `order_lifetime_secs` after it is signed (60 to
300, 120 where not set). Once it expires, the venue removes the order with no
help from galata.

- **Renewal.** galata-exec renews an order the algo keeps at two-thirds of its
  life, by `private/replace`, keeping its label.
- **A lapse.** An order that lapses unrenewed is stated in the report as the
  account's `last_lapse`.
- **The bound.** The lifetime bounds how long an order can outlive
  galata-exec and its guard together, **including a Mac that is off**.
  Cancel-on-disconnect is not used: it needs a key spanning every subaccount.

**Configuration**, in the machine's overlay only, with the ledger declaring
the wallet (`[ledger.account.<wallet>]`, venue `derive-xyz`):

```toml
[exec.derive-xyz]
network = "mainnet"
allow_mainnet = true
master = "purse"                         # the wallet's alias in the ledger
accounts = ["purse_s4", "purse_s5"]      # subaccounts alone; never shared
universes = { purse_s4 = "PRIME", purse_s5 = "RWA" }   # each account's, by the venue's name
agent_key_var = "GALATA_EXEC_DERIVE_SESSION_KEY"
guard_key_var = "GALATA_EXEC_GUARD_DERIVE_SESSION_KEY"  # a key of its own
exec_share = 0.4                         # ledger_share + margin's derive_share + this <= 1
# matching_share = 0.5, order_lifetime_secs = 120, key_check_secs = 300,
# max_wait_secs = 5, agent_key_warn_days = 14, heartbeat_stale_secs = 20
```

**Universes.** Each account states its risk universe, `PRIME`, `MIDCAP`,
`ALT` or `RWA`, and galata-exec checks it against the venue at start. An
order for an instrument outside its account's universe is refused before it
is signed.

**Deployment.** The two lines in `var/containers.conf` (`exec:derive-xyz` and
`exec-guard:derive-xyz`), their tokens
(`scripts/mint-service-tokens.sh exec-derive-xyz exec-guard-derive-xyz`),
and `scripts/install-services.sh exec:derive-xyz exec-guard:derive-xyz`.

**At each start** galata-exec refuses, naming why:

- the key's scope, subaccounts or expiry;
- an account's universe;
- a traded currency with no MMP limit;
- shares that sum past the whole.

Its report then says why it did not start (`start_refused`). Otherwise it
cancels every order an earlier run left, and rebuilds each strategy's window
from the venue's trade history by label.

**What health states** (`exec-derive-xyz.json`, `exec-guard-derive-xyz.json`):

- a start refused;
- a key expiring or refused;
- a currency frozen or unset, by alias and currency;
- an order lapsed;
- the guard's `cancel_all` refused, by alias.

No figure, wallet or subaccount id appears in either report.

**Halting and rolling back** are as on Hyperliquid:
`POST /v1/exec/derive-xyz/<alias>/halt`, then
`scripts/install-services.sh --uninstall exec:derive-xyz`. Anything left
lapses within the lifetime even if the guard is gone.
