# Operations

## Configuration and secrets

In production, [galata-vault](https://github.com/sercanatalik/galata-vault) is
the single source of configuration and secrets. The unpublished
`galata-datawatch-vault` binary fetches the configuration document once at
boot and passes it to the same validator the file binary uses. If the
configuration names a broker password, it fetches that secret once too. The
capture loop never holds the vault or the credential.

```sh
# Install the published galata-vault client, 0.5.0 or later, into ~/.cargo/bin.
curl --proto '=https' --tlsv1.2 -LsSf \
  https://github.com/sercanatalik/galata-vault/releases/latest/download/gv-installer.sh | sh

# Provision a project and environment. Keep the recovery kit gv init writes.
# For a trial, against a vault of your own (`gv-server local`, from its own
# installer). The deployment's is the hosted vault: see "Running as services".
gv init galata-datawatch --server http://127.0.0.1:8750
gv env add galata-datawatch/mainnet
gv config set datawatch --format toml --env galata-datawatch/mainnet < config/datawatch.toml
```

The binary opens the vault through the SDK's environment contract: set
`GV_SERVER`, then exactly one of `GV_TOKEN` or `GV_TOKEN_FILE`. A token file
must be mode `0600` or `0400`. Mint the smallest token the document needs:

```sh
# No [broker] block: configuration documents only.
gv token mint --scope config --env galata-datawatch/mainnet

# With [broker]: the document, plus only the named broker secret.
printf %s "$BROKER_PASSWORD" | \
  gv set GALATA_DATAWATCH_PASSWORD --env galata-datawatch/mainnet
gv token mint --scope read --only GALATA_DATAWATCH_PASSWORD \
  --env galata-datawatch/mainnet
```

`password_var` names an environment variable for the file binary, and a vault
secret for the vault binary. Use a child vault when credentials must be
cryptographically isolated between instances or venues. An allow-list is
server policy, not a second encryption boundary.

The broker secret is kept out of the capture process's environment. The
generated NATS authorization file still reads it from the NATS server's
environment.

**Archiving never waits for the broker.** Capture archives from its start
whether the broker answers or not, and what it does about the broker
depends on how the broker answers:

- **No answer at the start** (down, or a tailnet name that does not resolve
  while the tailnet is down): capture says so once and keeps asking in the
  background, after 1, 2, 4 … seconds and never more than a minute apart. It
  publishes once the broker answers, with no restart. Events produced
  meanwhile wait in the `queue`-sized channel and are dropped and counted in
  the status's `sink_dropped` once it is full.
- **An answer that refuses the identity**: a misconfiguration that will not fix
  itself. Capture does not start, or, if the refusal comes on a later attempt,
  flushes and stops, exiting non-zero with the identity and the password's
  variable named.
- **A connection that drops after it was made** is reconnected by the client,
  with capture archiving throughout.

## What capture spends at the venue

A venue's request budget is shared by every process behind one public
address. Capture's status file (`var/status/datawatch-<venue>.json`, and
`status.<venue>` on the bus) states its own draw under `requests`
(`capture-request-weight`):

| Field | What it states |
|---|---|
| `weight_last_minute` | the weight spent in the last full minute of the clock; 0 where nothing was asked |
| `weight_since_start` | the weight spent since this process started |
| `by_purpose` | the same, split: `walk` (the boot walk), `history` (declared widths and depths, filled after the subscription), `gap` (gaps published while running), `settle`, `reference` (reference and listing reads); they sum to `weight_since_start` |
| `allowance_per_minute` | the venue's stated weight a minute times `[capture] walk_share`; absent where capture fetches nothing |
| `refusals` | requests the venue refused for pace (HTTP 429) since start |
| `last_refusal_micros` | when the last refusal was; absent while there has been none |

A request is weighed when it is answered, by the venue's own rule and the
rows the answer carried: on Hyperliquid a page of bars is 20 plus one per 60
rows, so 5,000 bars is 104 and a settle of one bar is 21. A venue that counts
requests reads in requests. A refused or failed request is not weighed.

Read `weight_last_minute` against `allowance_per_minute`. A minute over the
allowance is not itself a fault, since the pace is planned from the expected
rows of each request. `refusals` rising is: another process behind the same
address is spending the budget, or the shares in `datawatch.toml` sum to more
than the venue allows.

The status's `walked` lists what the boot asked of each `walk_candles` width,
per instrument (see `docs/capture.md`).

## Scheduled maintenance

Capture writes the archive, and four one-shot tools maintain it. **The tape
exists only when `galata-tape-rebuild` runs**, so it needs a schedule. The
schedule is `py/`: a [cereyan](https://github.com/sercanatalik/cereyan) lane
whose flows only call the release binaries as subprocesses.

| Flow | Runs | When (UTC) |
|---|---|---|
| `compact-the-archive` | `galata-compact --closed-hours` | hourly at :20 |
| `project-the-recent-days` | `galata-tape-rebuild --replace`, today so far, per declared venue; the 00:40 run also the last 3 closed days, then `galata-compact --tape-receipt-days` | hourly at :40 |
| `report-what-retention-would-expire` | `galata-retain`, report only | Sundays 01:30 |
| `judge-the-record` | `galata-watch`, which writes its report to `var/status/watch.json` | hourly at :05 |
| `rebuild-one-day` | `galata-tape-rebuild --replace <venue> <date>` | on demand, for backfills |
| `derive-the-covariance` | `galata-quant-signals varcov`: the EWMA covariance, computed and committed in Rust | :15 and :45 |
| `derive-the-signals` | `carry`, `jumps`, `liquidity`, `basis`, `flow`, `moments`, `cascade`, `leadlag`, `activity`, `realvol` and `macro`, in that order, each by `galata-quant-signals <signal>`, which computes and commits. The lane has no Python calculator (`retire-galata-research-from-production`). Not `varcov`, whose writer is `derive-the-covariance`, nor `backtest`, which reads `varcov`'s horizons | :15 and :45 |

**The record's judge reports where its report can be read.** On every run,
`galata-watch` writes `watch.json` to the status folder:
- when it judged and how many partitions it checked;
- each finding as observed, expected and where;
- a run with nothing to check, and one that could not judge, each stated as
  a finding.

The deployment's health reads that report. The lane's own run store keeps
only its exit.

As a service, the lane runs in its container (Services in containers, below).
By hand, for development:

```sh
cargo build --release              # add --features rh-chain if it is declared
uv sync --project py
cd py && CEREYAN_HOME=~/.cereyan-galata uv run cereyan serve . --no-open
```

- **The EWMA covariance is computed in Rust** (`add-galata-quant`).
  `galata-quant-signals varcov` (crate `galata-signals`, not published) reads
  the tape's candles, computes the EWMA horizons declared in
  `py/signals/signals.toml` (30m from 1m bars, 1d and 1w from 1d) with
  galata-quant, and commits the rows itself, field for field as `py/signals`
  wrote them (held to it on the record, `design/measured.md`). galata-quant is
  the one implementation of proven arithmetic: galata-research's
  `gr.models.corr` calls the same code through its Python bindings. It is the
  covariance's one writer: `derive-the-signals` runs no `varcov`. The same
  tool computes the fitted horizons (5m, 1h, 4h;
  `port-fitted-covariance-to-rust`): a GARCH-family margin per instrument
  fitted by galata-quant at every run, CCC, and Σ of the next bar, with
  hour-of-day factors at 5m and 1h. A fitted horizon is computed only when
  it names in `verdict` the recorded re-run its declaration rests on
  (galata-research `planning/preregistered/fitted-rerun-in-rust.md`);
  without one it is skipped, and the run says so. A horizon may declare its
  `instruments` (30m, 5m, 1h and 4h cover seven liquid markets, the owner's
  choice); a close where one of them has no return is written absent,
  naming it. A fitted horizon under its `min_obs` (500 joint returns) is
  written absent with the count and the instrument whose first return starts
  the sample.
- **Every signal is computed and committed in Rust** (`port-ten-signals-to-rust`,
  `port-realvol-to-rust`). `galata-quant-signals <signal>` reads the tape,
  computes with galata-quant and writes `kind=signals` through
  `galata_datawatch::signals` itself. Each horizon's model is declared in
  `py/signals/signals.toml`, the one file of that folder the flows image
  holds. **`py/signals` is a development oracle**
  (`retire-galata-research-from-production`): the Python calculators the
  signals below were first written in, kept to compare the Rust writer
  against and to write the Rust tests' fixtures, and run only from a
  developer's environment (`uv sync --project py/signals`, which fetches
  galata-research, private and pinned by commit, with your own git
  credentials). The flows image holds no Python signals environment and no
  research library, and building it needs neither;
  `scripts/check-no-research-in-lane.sh` fails if a flow names the Python
  calculator or the image definition names galata-research or `py/signals`'
  environment. Its tests are not in CI, which cannot fetch a private
  repository: the Rust tests, which are, read the fixtures it wrote. The
  descriptions below name each signal by its Python calculator, as it was
  first written. A row is appended only when a bar of its width
  has closed, so a figure is stale when `now > asof + width + 30 min`.
  The same run writes `beta` (to BTC), `absorption`, `surprise` (the last bar
  against the Σ forecast before it) and `turbulence`, all from the same fit.
  `galata-signals carry` then writes each instrument's funding carry every
  hour: settled trailing means, excess over the dex baseline, and the live
  rate as a nowcast. It says when settlements have stopped.
  `galata-signals jumps` flags each instrument's 5m jumps (Lee–Mykland) and
  states the last day's jump share (Huang–Tauchen) and jump intensity.
  `galata-signals liquidity` measures each hour's time-weighted quoted spread
  and touch depth, the effective spread and 5 s impact, and Amihud.
  `galata-signals basis` measures each hour's premium over the oracle
  (time-weighted), mark against oracle and the open interest's change. For
  an `xyz` perp it also stores the hour's share in the CME Globex session:
  outside it trade.xyz's oracle follows the venue's own book, so the premium's
  z is taken only for an hour wholly in session, against others that were.
  `galata-signals flow` measures who pushed the price: order-flow imbalance
  at the top of the book and its fit to the 10-s returns, the trade and queue
  imbalances. `galata-signals moments` gives each day's realized skewness and
  kurtosis from 5-minute returns, and their 7-day means; an `xyz` perp's
  from the returns wholly in its Globex session, without the reopening jump.
  `galata-signals cascade` infers each hour's forced closures from open interest falling
  with the price, an upper bound, since the venue flags no liquidation publicly.
  `galata-signals realvol` forecasts each instrument's volatility tomorrow and
  over the next week by HARQ on its daily realized variance from hourly bars,
  and stores the forecast's own out-of-sample loss beside yesterday's RV's and
  the 30-day mean's.
  `galata-signals macro` states each declared asset class (crypto, equities,
  commodities, bonds, usd) as negative, neutral or positive at each
  three-hour close in UTC (`add-macro-signal`), written by the :45 run after
  it. A class's change is the weighted log change of its markets' oracle
  prices over 3 and 24 hours, a dollars-per-unit quote inverted so `usd` reads
  as the dollar's strength. `bonds` is in basis points of yield, +1 being
  yields up and -1 yields down (bond prices up): a yield's change is its
  difference, and TLT's price change is inverted and scaled by its duration;
  `score = 0.7 × r24/θ24 + 0.3 × r3/θ3` and the state leaves 0 at ±1
  (`[macro.3h]` in `signals.toml`: 1% a day, 0.5% for `usd`, 2.8 bp for `bonds`, so that a day's move of 4 bp alone leaves neutral). A class with a
  market that has no oracle print at one of the three times is absent,
  naming it. Its markets off the main dex are pinned in `config/datawatch.toml`.
  `galata-signals leadlag` measures whether BTC's mid moves before each other
  instrument's (shifted Hayashi–Yoshida, to ±30 s). `galata-signals activity`
  judges each hour's trading against the same hour on the same kind of day.
  Each fitted horizon also states each instrument's next-bar VaR and ES
  (`tail`, filtered historical simulation), and `galata-signals backtest`
  judges those daily against the bars they forecast.
  The fitted horizons (5m, 1h, 4h) declare constant correlation (CCC), the
  operator's choice, with the evidence in `signals.toml`. Each also writes
  `constancy`, Engle and Sheppard's test that its correlation has stayed
  constant over the last 30 days: a small p is CCC failing. `galata-watch` flags two consecutive windows below
  `[watch] max_constancy_p` as a correlation regime flag. `monitor` is the
  sequential alternative, Wied and Galeano's monitor over calendar epochs,
  whose false-alarm chance is bounded per epoch. `galata-watch` reports its alarm, with the pair and the date of the change,
  when `[watch] monitor_alarms = true`. A fitted horizon
  also stores `correlation_target`, the R̄ its model reverts to (under CCC,
  its correlation), and `galata-watch` reconciles it against `derive`'s equal-weight ρ over
  the same window when `[watch] max_correlation_target_gap` is declared: a
  Python defect shows up against Rust.
- **The lane fetches no history.** No signal reads data from outside the
  record. Published history is fetched by hand with `galata-history` (its own
  repository; data in `~/marketdata`), never on a schedule.

- **Comparing two writers of a signal.** A calculator moves from
  `py/signals` to `crates/galata-signals` only after both are shown to write
  the same rows (`move-signals-to-rust`). `galata-signals-compare` runs both
  for one signal at one instant and compares their rows field for field:
  `value` and `n_eff` within a relative tolerance (1e-12 unless given),
  `params` as parsed JSON, `code` not at all, everything else exactly. A
  figure against a refusal is a difference whatever the tolerance.

  **On the development Mac, on a scratch root, never on the record.** It
  refuses a root without the `SCRATCH` marker, a root named as the record
  (`--record`, or `GALATA_VAR`), and a tape a writer holds. Neither
  calculator commits, so the same comparison can be run again.

  ```sh
  # A copy ending the day before the instant; a covariance needs its whole candle history.
  scripts/make-scratch-root.sh ~/scratch/compare --record var \
      --from 2019-01-01 --to 2026-12-04 --kinds candles,signals
  cargo build -j 4 -p galata-signals
  target/debug/galata-signals-compare varcov --var ~/scratch/compare \
      --config py/signals/signals.toml --now 2026-12-05T00:15:00Z --horizons 30m,1d,1w --record var
  ```

  It prints what each calculator said, the rows from each, those matched and
  left out, the tolerance and the largest difference found, then every
  difference with its key, its field and both values. Status 0: the writers
  agree; 1: they differ, or one did not run; 2: a bad argument or a refusal;
  3: both had nothing to do, and no rows were compared. The scratch root is
  never made inside the record's root: that is the folder the containers
  share.

  Two things decide whether a difference means anything
  (`design/measured.md`, 2026-12-12). **The instant must be later than the
  copy's last bar**: `galata-quant-signals` reads to the end of the tape,
  and `--now` only stamps its rows, so end the copy the day before. And
  **`py/signals`' `varcov` is an oracle for 30m only when every instrument
  of that universe traded the whole newest half hour**: otherwise the Rust
  writer states the horizon absent, as specified, and the Python one writes
  the half hour before.

  **A signal with periods is compared a period at a time, over a span**
  (`port-ten-signals-to-rust`). `--asof <period end>` names the period for
  both writers, so one scratch root serves many, and
  `scripts/compare-signal-span.sh` runs a list of them and totals the
  result: one line a period, each report kept under `--log`.

  ```sh
  scripts/compare-signal-span.sh basis --var ~/scratch/compare \
      --config py/signals/signals.toml --now 2026-12-12T12:00:00Z \
      --compare target/debug/galata-signals-compare --record var \
      -- 2026-12-05T08:00:00Z 2026-12-05T09:00:00Z 2026-12-05T10:00:00Z
  ```

  `--floor <f>` (at most 1e-9, zero unless given) lets two numbers within
  `f` of each other agree whatever their ratio, for a figure that sits at
  zero; the report counts the pairs that agreed only by it. `jumps`, like
  `varcov`, takes no `--asof`: it is compared on a copy ending the day
  before the instant.

  **The fitted horizons are compared with `--reported 5m,1h,4h`**
  (`port-fitted-covariance-to-rust`, design D6): two fits find their own
  optimum, and a fitted model is accepted by re-running its registered study,
  not by a tolerance. Their figures are measured and reported, a largest
  relative difference per signal and measure; their keys, absent reasons,
  spans, model and the words of their params are still held exactly, and
  their turbulence, which no model makes, at `--tolerance`. Where each
  galata-quant fit stands against arch's likelihood is checked apart
  (`design/measured.md`, 2026-12-13).

  It is not in the flows image: it needs `py/signals`' environment
  (`py/signals/.venv/bin/galata-signals`, or `--python`), which only a
  developer's environment has.

- **The session calendar's closures file.** `basis` and `moments` judge an
  instrument of a session dex only in Globex's external session. The hours
  are a rule in `crates/galata-signals/src/sessions.rs`; the days the
  exchange is closed are `crates/galata-signals/data/globex-closures.toml`,
  generated from galata-research's exchange calendar and built into the
  binary. A time outside the file's first and last dates is refused, never
  guessed. `scripts/check-globex-closures.sh` fails once the file ends
  within 90 days. To extend it, run galata-research's generator with
  `py/signals`' own interpreter, which holds galata-research at the commit
  the signals are pinned to (two runs write the same bytes):

  ```sh
  py/signals/.venv/bin/python ../galata-research/scripts/write_globex_closures.py \
      crates/galata-signals/data/globex-closures.toml --first 2025-01-01 --last 2031-12-31
  py/signals/.venv/bin/python py/signals/tests/write_session_fixture.py
  cargo test -j 4 -p galata-signals
  ```

  The second command rewrites the hours the Rust rule is tested against.
  Then rebuild the image: the file is read when the binary is built.

- **Repairing a period stored short.** The signal's writer computes that
  period again from the tape with `--asof <period end> --redo` and the rows
  are appended beside the short ones; a reader takes the newest computation.
  Which writer is the signal's is in `py/flows/signals.py`. A signal in
  `RUST` is repaired by one command, which commits:

  ```sh
  # from the repository's root
  target/release/galata-quant-signals carry --var var --config py/signals/signals.toml \
      --asof 2026-12-05T09:00:00Z --redo
  ```

  A daily signal's period ends at midnight UTC. `realvol`'s day, which reads
  no bar closing after the day it is given:

  ```sh
  target/release/galata-quant-signals realvol --var var --config py/signals/signals.toml \
      --asof 2026-12-05T00:00:00Z --redo
  ```

  Without `--redo` a period already stored is left alone (status 3), and a
  time that is not a period's end, or a period the tape does not yet hold
  whole, is refused (status 2). `jumps` and `varcov` follow their bars'
  closes and take no `--asof`. Before every signal moved to Rust, a
  period was repaired from a developer's environment with the Python
  calculator and `galata-signals-commit`; the hours stored before
  `wait-for-the-tape` and `hold-the-tape` were repaired so, and the commands
  are kept as the record of it:

  ```sh
  # from the repository's root, with the deployment's configuration
  export GALATA_CONFIG="$(scripts/compose-config.sh)"
  redo() {  # <signal> <period end>
    uv run --project py/signals galata-signals "$1" --var var --out var/signals-staging/redo.arrow --asof "$2" --redo \
      && target/release/galata-signals-commit var/signals-staging/redo.arrow
  }
  for h in 19 20 21 22 23; do for s in liquidity basis flow carry; do redo $s 2026-09-28T$h:00Z; done; done
  for s in liquidity basis flow carry cascade; do redo $s 2026-09-29T00:00Z; done
  ```

- **The lane has its own cereyan home.** `~/.cereyan` is shared with every
  other cereyan project on the machine, and a server started there would
  schedule their flows too.
- **One configuration per deployment, composed at every start.** Every
  service reads `var/datawatch.local.toml`, which is generated: the committed
  `config/datawatch.toml` followed by this machine's
  `var/datawatch.overlay.toml`, which holds only its `[broker]` and `[ledger]`
  tables (names, never values). So a committed change reaches each service at
  its next start, with nothing copied by hand. The overlay adds tables and
  never changes a committed one: a table in both is refused by name. Edit the
  committed file or the overlay, never the generated document; a hand edit
  to it refuses the next start rather than being lost. With no overlay,
  services read the committed file. `scripts/compose-config.sh` composes it
  by hand (`--check`, `--vet`), and `--migrate` turns a hand-kept local
  document into an overlay once, only if the result reads exactly as it did
  (`compose-deployment-config`).
- **Build the features your venues need.** A binary that cannot speak a
  declared venue rejects the whole configuration, and every scheduled job
  fails with the venue's name until the build matches.

Several things are ruled out by construction, and
`scripts/check-python-flows.sh` enforces them over the lane's import graph:

- **No credentials are passed.** A job's environment is built from scratch
  (`GALATA_CONFIG`, `PATH`, `RUST_LOG`, `NO_COLOR`). The rebuild uses
  `AdapterConfig::for_replay`, which withholds keyed providers, so a keyed
  chain venue can be projected every night without a key in reach.
- **Nothing deletes.** `galata-retain --delete` is not a flow, because
  cereyan's MCP `run_flow` can start any registered flow.
- **The scheduler holds no state that matters.** The projection takes a fixed
  window, not a cursor, so deleting cereyan's store changes nothing.

## Running as services

On macOS the deployment runs as launchd agents (`com.galata.*`). They are
rendered from one tracked template and restarted whenever they exit.

| Service | Listens on | Reads |
|---|---|---|
| `nats` | `127.0.0.1:4222` | every broker identity's password |
| `capture:<venue>` | outbound only | its venue's configuration and credentials |
| `flows` (cereyan) | `127.0.0.1:4200` | nothing |
| `markets` | this Mac's tailnet name, port 8780 | the `markets` broker password and its clients' tokens |
| `risk` | nothing (it calls out) | the `risk` broker password and its galata-markets token |

```sh
cargo build --release --workspace --bins           # every binary, never one: the lane runs them in place
scripts/install-services.sh                        # nats, capture:hyperliquid, flows, markets
scripts/install-services.sh capture:rh-chain       # add a venue
scripts/install-services.sh --uninstall flows      # remove one
scripts/install-services.sh --status               # every com.galata.* agent, whether it would restart, twins, token expiry, stale builds
scripts/run-service.sh --check markets             # a start's preconditions, token included; starts nothing
scripts/vet-config.sh new.toml                   # would every deployed binary accept this document? ask first
```

Secrets come from the hosted vault, which
[galata-vault](https://github.com/sercanatalik/galata-vault) runs in a
container of its own (`deploy/apple-container`), on this Mac's loopback at
`127.0.0.1:8750` and on the tailnet. It is kept running like a service, as
`vault-hosted`: `gv-container run` from the galata-vault checkout beside this
one (`GALATA_VAULT_CHECKOUT` moves it), in the foreground under `KeepAlive`.
It starts sealed, and services don't mind: each reads `gv-server` with its
own token whether `gv-web` is sealed or not. Unsealing is for a person using
the UI. `--uninstall vault` removes the agent of the vault this deployment
once ran itself (`gv-server local`), and `vault` installs nothing.

```sh
../galata-vault/deploy/apple-container/gv-container down   # the copy `up` started, if any
scripts/install-services.sh vault-hosted                   # launchd keeps it running from here
```

First-time setup on a new machine, once the hosted vault answers:

```sh
cp config/secrets.env.example var/broker.env && chmod 600 var/broker.env   # then give each name a value
scripts/provision-vault.sh <vault address>   # project galata-datawatch, env .../prod, every secret var/broker.env gives a value
scripts/required-secrets.sh --missing        # the names the project still lacks; none, before a service is installed
scripts/mint-service-tokens.sh               # var/tokens/<service>.gvt, mode 0600, valid 365 days
scripts/carry-secrets.sh --from … --to … NAME …   # what lives nowhere but another vault: a ledger's addresses and fingerprint key
```

**Carrying between two projects of one name**, such as a deployment's project
and its copy on another machine: the keychain names an owner key by project
and environment, not by `GV_HOME`, so only one of the two can keep its key
there. Recover the other into a home of its own with `GV_CREDENTIAL_STORE=file`
and name that side's store (`--from-store file` or `--to-store file`).
`carry-secrets.sh` refuses two homes of one project that would both use the
keychain.

- **Each service reads only its own secrets**, through a token minted for it
  alone: `run-service.sh` execs `gv run --only NAME -- <command>` with that
  token's file. No secret goes into a plist, since launchd leaves plists
  readable by every user.
- **`gv` must be 0.5.0 or later, and the scripts refuse an older one.**
  Before 0.5.0, `gv` ignored a token file and read through the owner key,
  which this machine holds, so `gv run` gave any service every secret. From
  0.5.0 it uses the token or refuses, and refuses a name outside the token's
  allow-list rather than starting the command without it.
- **The vault's client is the installed release.** The scripts run `gv` from
  `~/.cargo/bin`, where its installer puts it; set `GALATA_VAULT_BIN` to use
  another directory. Only `vault-hosted` needs a galata-vault checkout, for
  its launcher; the services themselves need none.
- **A vault that does not answer is not a refused token.** A service does
  not start without its secrets, and its log says which of the two it was:
  start the vault, or re-mint the token.
- **The recovery kit** is written to `var/galata-datawatch-recovery.gvkit`.
  It is the only way to recover the project, so move it to offline storage
  and delete that copy.

### After a reboot, with nobody here

The deployment comes back by itself after a reboot, including one after a
power cut (unattended-restart). The chain, and what holds each link:

| Step | What does it | If it is missing |
|---|---|---|
| The Mac powers on after a power cut | `pmset autorestart 1` | it stays off |
| The session starts | automatic login, as this user | nothing below runs until someone logs in |
| The console locks | `console-lock`, with screen lock `immediate` | the session stays open at the console |
| The container system starts | `container-system` | every service is refused, and retried every 10 s |
| The vault starts, sealed | `vault-hosted` | every service that reads a secret is refused, and retried every 10 s |
| Every service starts | each agent's `KeepAlive`, retrying every 10 s until its dependencies answer | — |
| Someone is told | `boot-report`, through the watcher: back within 5 minutes, or which job is not and why | nobody knows it rebooted |

```sh
scripts/install-services.sh vault-hosted container-system console-lock boot-report
scripts/install-services.sh --status   # HOST: automatic login, screen lock, restart after power loss
```

The three HOST settings are a person's to make, and `--status` flags each one
that is missing with what to do. Automatic login is in System Settings > Users
& Groups > Automatically log in as. It needs the admin password, and FileVault
off (it is). **Installing `console-lock` locks the screen**, since loading it
runs it.

Not covered: while the Mac is off, a resting order on Hyperliquid stays on the
book (no dead-man's switch on the sub-account, `docs/execution.md`). Coming
back by itself shortens that gap; it does not close it.
- **Tokens expire** after 365 days, the server's maximum. `--status` shows
  each one's date and days left. Inside 30 days it reads `WARN`, and every
  start of that service logs a warning (`galata-token-expiry` asks
  directly). Re-run `mint-service-tokens.sh` and reinstall the services
  before then. A re-mint revokes the tokens it replaces, by the ids kept in
  `var/tokens/<service>.id`.
- **A deploy rebuilds every binary.** The lane and the services run
  `target/release` in place, so a binary nobody rebuilt keeps running the old
  code. Rebuilding only `galata-compact` for a fix left `galata-watch` judging
  by the old rule, and every hourly judge failed on the pages the fix kept.
  `--status`'s BUILD section names each binary built before a commit to its
  sources, and names that commit.
- **Stopping is clean.** Capture treats SIGTERM as a shutdown: it flushes,
  and the next start records the outage as `downtime`, not a crash.
  Installing a service twice replaces it, and a hand-started copy is stopped
  first, because two captures of one venue would be two writers to one
  archive.

Logs are written to `var/logs/<service>.log`.

## Services in containers

Every service runs in a container of its own, under Apple's
[`container`](https://github.com/apple/container) (1.7 or later, started
once by hand so it can install its kernel). Its line in
`var/containers.conf` states its CPUs and memory. A service with no line does
not start, and the refusal names the service and the missing limit: there is
no native start to fall back to. The one native service, galata-tower, was
retired on 2026-11-28.

```sh
scripts/build-images.sh                                  # galata-datawatch, galata-nats, galata-flows
cp config/containers.conf.example var/containers.conf    # then check each service's CPUs and memory
scripts/run-service.sh --check capture hyperliquid       # the whole line it would start; starts nothing
scripts/install-services.sh capture:hyperliquid          # restart it, now in its container
scripts/install-services.sh --status                     # CONTAINER: state, image, the tree it was built from, limits
```

| Service | Image | Is given | Reached at |
|---|---|---|---|
| `capture:<venue>` | `galata-datawatch` | the archive and the status folder; where `[capture] staging` is stated, its staging volume `galata-capture-<venue>-staging` too | nowhere |
| `ledger:<venue>` | `galata-datawatch` | its record, its projection and the status folder | nowhere |
| `nats` | `galata-nats` | its server configuration, the generated authorization file and a volume of its own | this Mac's tailnet name, port 4222 |
| `flows` | `galata-flows` | the archive, the tape, the status folder (the record judge's report) and the signals' state (`var/signals-state`, which no calculator writes now), and a volume of its own | nowhere |
| `markets` | `galata-markets` | the archive, the tape, the status folder and the ledger's projection, **read-only**; never the ledger's record | this Mac's tailnet name, port 8780; and, where `[markets.admitted]` is declared, this Mac's loopback at the port it names, for Tailscale Serve |
| `risk` | `galata-markets` (it builds `galata-risk`) | the composed configuration only; the book is read from galata-markets | none |
| `algo:<name>` | named on this Mac alone (`GALATA_ALGOS_IMAGE`, or `var/algos.image`); built in the algo's own repository | the composed configuration and the status folder, for its report; nothing of the record | none |

- **The limits are stated, never defaulted.** A container given none gets
  4 CPUs and 1 GiB whatever it runs. A service's line states both, and a
  line that states one is refused by name.
- **Secrets arrive on standard input.** `run-service.sh` reads a service's
  secrets on the Mac with that service's token, and writes them to the
  container, where `with-secrets` receives them. No token
  enters a container. Not `container run -e`: Apple's container writes what
  it is passed that way into its own state, where `container inspect` shows
  it.
- **The broker answers at this Mac's tailnet name and nowhere else.** Its
  port is published on the tailnet address, which a container and another
  machine both reach; `tailscale serve` does not answer a container. While
  the tailnet is down the broker is refused, not published elsewhere. Set
  `[broker] url` to `nats://<this Mac's tailnet name>:4222` when it moves.
- **One port is on loopback: galata-markets' listener admitted by tailnet
  login.** Every other reached port is on the tailnet address. This one is
  the exception because Tailscale Serve, which states the login of the
  device asking, proxies only to its own machine. It exists only on a host
  whose overlay declares `[markets.admitted]`; the launcher reads the port
  from that table, so the port published is the port listened on. Its
  credential is the login Serve states, never a token, and it refuses a
  request that did not come through Serve. A container on the host is not
  admitted: it cannot connect round Serve, and through Serve it either cannot
  connect (Tailscale's Mac app) or is refused for stating no login
  (Homebrew's `tailscaled`). That is how Tailscale and `container` behave and
  not a promise of either: run `scripts/admitted-listener-check.sh <Serve's port>` after a
  deploy and after an update of either. A process under this Mac's own
  account does reach it and is treated as the owner, as it already reads the
  vault. [The service page](galata-markets.md) has the setup.
- **A stopped Tailscale is started again within ten minutes**, by the
  `tailnet` service (`scripts/install-services.sh tailnet`). Every service
  answers on the tailnet address and reaches the others by it, so a stopped
  Tailscale takes the deployment off the air while each service still shows
  as running: on 2026-12-07 it was stopped for 68 minutes, galata-exec
  exited, and an algo with open positions could neither hear the market nor
  send a stop. The service is a launchd job on this Mac itself, in no
  container and with no secret: every ten minutes, and once when loaded, it
  runs `scripts/tailnet-up.sh`, which does a bare `tailscale up` when
  Tailscale reports `Stopped` (with any flag, a Tailscale whose settings are
  not the defaults refuses it). **Running is not always up**: when
  galata-markets answers `/v1/health` on its container's own address but not
  on the tailnet address, twice, the pass restarts Tailscale (`down`, `up`);
  when galata-markets answers nowhere, or is stopped, it does nothing. Any
  other state is left alone. A Tailscale that needs
  signing in, or whose app is not running, is reported and left for a
  person. It writes to `var/logs/tailnet.log`, one line when the state
  changes and one for each start. **To stop Tailscale on purpose, remove the
  service first** (`install-services.sh --uninstall tailnet`), or it is
  started again at the next pass. `--status` lists it as
  `com.galata.tailnet`.
- **The broker keeps its streams on a volume of its own**, `galata-nats-store`
  at `/data`, made at its first start and handed once to the image's user.
  Nothing else reads it: it is **a cache of what the archive, the ledger and
  `var/state` hold**, so removing it (`container volume rm galata-nats-store`,
  with the broker stopped) costs the window and nothing else. The buckets
  galata-markets alone writes (`ALGOS`, `STRATEGIES`, `WATCHLIST`, `EXEC`) are kept in
  `var/state` too, and galata-markets rebuilds them from it on an empty volume
  (see "The state folder"). The algo records' change log, `ALGO_CHANGES`, is
  not rebuilt: after a removal `GET /v1/algos/{name}/changes` starts empty,
  and `var/state/algos.jsonl` holds the same changes; algo numbers and old
  client ids are read from it too, so none is given again. `config/nats-server.conf` caps the volume, and the
  cap must exceed the streams' byte caps together. The container runs
  `galata-bus`, which applies the stream table once the server answers and is
  the server meanwhile.
- **Capture stages its flushes on a volume of its own**, where `[capture]`
  states `staging` (an absolute path inside the container, `/staging`) and
  `promote_secs` (`stage-capture-segments-in-its-volume`). Each flush is
  durable there, so a crash still costs `flush_secs`. Every `promote_secs`,
  and at every flush while the broker is missing events, capture merges each
  staged partition and copies one segment into the archive. A start promotes
  what a previous process left before anything reads the archive; a clean
  stop promotes everything. Why: each container is a VM, and the host holds
  a vnode for every archive file a VM has seen once another VM's compaction
  removes it. At a two-second flush the host ran out on 2026-12-09, and every
  process got "Too many open files in system" (`design/measured.md`, "Files
  the host holds for capture").
  - **The volume is not a cache.** `galata-capture-<venue>-staging` (1G,
    made at the first start that stages) holds payloads nothing else holds
    until they are promoted. `install-services.sh --status` shows what each
    holds (VOLUME). Stop the capture cleanly first, which empties it; removing
    it otherwise loses up to `promote_secs` and whatever a failing promotion
    kept, which the next start reports as `crash_unflushed`.
  - **The archive lags by up to `promote_secs`.** The tape rebuild, backups
    and compaction are hourly or daily and do not notice. Markets' fills read
    the archive within 10 seconds of a declared hole, which the promotion at
    every flush covers. If `galata-watch` is given `max_record_age_secs`, it
    must exceed `promote_secs + flush_secs`.
  - **Turning it on or off is a configuration change at a restart.** The
    keys live in the committed `config/datawatch.toml` (`[capture]`, which an
    overlay may not change), and an image that predates them refuses them. So:
    build and deploy the image first, then state the keys and restart each
    capture. **To turn it off or roll back**: stop the capture cleanly, check
    VOLUME shows `0 payloads`, remove the keys, then start it on the older
    image. A capture killed while staging must first be started once on an
    image that stages, which promotes what it left.
- **The broker's memory limit follows what it keeps.** 256M was measured
  serving capture and the status subjects, before it kept a window. With two
  hours of nine instruments kept it uses 329 MiB, most of it the guest's
  cache of the store; the server itself is under 80 MiB. 1G leaves room for
  fifty instruments' window (`design/measured.md`, "The bus's window, full").
- **A container is given its own roots**, where `[paths]` and `[ledger]` put
  them, and a copy of the configuration taken at each start. A root that
  does not exist is refused, never created.
- **The lane runs every flow in its container, the signals lane among them**
  (`containerise-the-signals-lane`). Its signals are `galata-quant-signals`'s,
  a release binary of this repository, so `build-images.sh flows` needs no
  galata-research checkout, bundle or credential
  (`retire-galata-research-from-production`); the image holds no research
  library and no Python signals environment. A machine that built the
  image before keeps `var/cache/galata-research.git`, which nothing reads
  now and can be deleted. `var/signals-state` is mounted read-write; no
  reference store is mounted.
  `container exec galata-flows cereyan runs ls` looks at the lane.
- **Images are built from a tree someone can name.** `build-images.sh`
  refuses uncommitted work, labels each image with `git describe`, and
  gives the builder 8 CPUs and 12 GB: at its default 2 GB the linker is
  killed.
- **An algo is a service of its own** (`add-algo-runner`). Each `algo:<name>`
  line in `var/containers.conf` is one algo, run by `galata-algo`'s runner
  from an image its own repository builds; this repository names no algo,
  and `scripts/check-algo-names.sh` fails if a name the machine states is in
  a tracked file. Adding one never touches galata-markets:

  ```sh
  scripts/algo-token.sh <name>                    # its token into the vault; prints only its SHA-256
  # create its paper account, then, as the operator:
  #   PUT /v1/algos/<name> {"strategy": ..., "alias": ..., "token_sha256": ...}
  #   (a real account adds "venue": ... and "limits": {...})
  echo 'algo:<name>    1     256M' >> var/containers.conf
  scripts/mint-service-tokens.sh algo-<name>      # its read token: the algos password and its own token
  scripts/install-services.sh algo:<name>         # it starts disabled; enable it from the desk
  ```

  Its image carries the private binary as `galata-algos` and this
  repository's `deploy/container/with-secrets`. It is handed the one `algos`
  bus password, which may only read, and its own galata-markets token.
- **The stated limits must fit this Mac.** Every `container` is a VM of its
  own, and `container` accepts limits beyond the machine, which then swaps. A
  start whose stated memory, every line of `var/containers.conf` together,
  exceeds this Mac's is refused, naming both. Containers outside this
  repository (galata-vault, galata-watcher, the image builder) are counted by
  a `reserve` line, which starts nothing. `--status` shows the totals.
- **A check starts nothing.** `scripts/check-container-launch.sh` holds the
  rules above against the launcher's own text and the lines it would start.

## Production and development

A deployment is **production** or **development**, stated in an untracked
file of the machine's own, `var/deployment.toml`. With no such file a
deployment is production, as every deployment was before roles existed. The
launchers alone read it: no service's configuration carries a role.

```toml
[deployment]
role = "development"                          # or "production"

[leaf]
remote = "<production's tailnet name>"        # development: receive production's market data
# listen = true                               # production: accept development's leaf

[tape]
source = "<production's host>:<path to its var/tape>"   # development: copy production's tape
```

**A development deployment subscribes to no venue.** It takes its market data
from production, over a NATS leaf connection, and never draws on a venue's
per-address data limits itself:

- **Production listens.** With `[leaf] listen = true`, its broker opens a
  leaf port, 7422, published on its tailnet address alone, and runs in the
  JetStream domain `production`.
- **Development dials.** With `[leaf] remote`, its broker connects to
  production's as the identity `dev-feed`, in the JetStream domain
  `development`. `dev-feed`'s password, `GALATA_BROKER_PASSWORD_DEV_FEED`, is
  in both vaults: production checks it, development connects with it. It
  must be letters and digits alone, since it goes into the leaf URL
  unescaped.
- **What crosses is one way.** `dev-feed` is a user of the generated table
  (`config/nats-authorization.conf`), admitted on the leaf port alone. It may
  receive `markets.>`, `listings.>` and each venue's `status.<venue>`, and
  may publish nothing into production. Production's other status, its
  accounts, orders and records never reach development. Nothing development
  publishes reaches production, and neither side's streams can be read or
  changed from the other. `check-grant-coverage.sh` holds those grants, and
  `crates/galata-broker/tests/dev_feed_leaf_live.rs` proves each direction
  on two running brokers.
- **Development stores what arrives in its own streams**: production's prices
  land in development's MARKETS window, as if its own captures had published
  them.

**Development's tape is production's.** Development runs no flows. Its
`tape-copy` job copies production's tape hourly at :55, after production's
projection (:40) and signals (:45), with `rsync` over ssh. Files change only
once a whole transfer has arrived, so a copy that fails leaves the tape as it
was. Each run reports to `var/status/tape-copy.json`: its last success, or
the failure and its cause.

```sh
scripts/run-service.sh --check tape-copy      # where it copies from and to; copies nothing
scripts/install-services.sh tape-copy         # development only
```

**The launchers hold the roles.** On development, `install-services.sh`
and `run-service.sh` refuse `capture:*` and `flows`, naming the role. On
production they refuse `tape-copy`. A malformed `var/deployment.toml` refuses
every service: an unknown role, a development role with no `[leaf] remote`,
or a remote with a scheme or a port.
