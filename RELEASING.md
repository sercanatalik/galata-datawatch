# Releasing galata-datawatch

Four crates go to crates.io together. One command sends them:

```sh
cargo publish --workspace
```

**0.1.0 was published on 2026-09-29**, from `4ad9350`. The names exist on
crates.io now, so the token the first run needed (below) should not be needed
again once a trusted publisher is configured.

## What goes, and what does not

| Crate | Publishes | Why |
|---|---|---|
| `galata-wire` | yes | the vocabulary |
| `galata-segments` | yes | the record's listing, standalone and useful alone |
| `galata-broker` | yes | the bus |
| `galata-datawatch` | yes | the capture, the tape and the venue seam |
| `galata-datawatch-vault` | **no** | `publish = false` |

`galata-datawatch-vault` exists so that the four above take no vault
dependency, and `cargo publish --workspace` skips it without being told —
the same wall `check-vault-reach.sh` holds at build time, holding at
publication time for free.

`scripts/check-release-doc.sh` holds this table to the manifests in both
directions: a crate that publishes and is missing here fails, and so does a
name here that does not publish.

## Cargo does the ordering

crates.io will not take a crate whose dependencies are not already there, and
these depend on each other:

```
  galata-wire        no sibling
  galata-segments    no sibling
  galata-broker      wire
  galata-datawatch   wire, segments, broker
```

`cargo publish --workspace` resolves that itself. Observed on cargo 1.98.1 with
`--dry-run`, which packages and verifies everything and uploads nothing:

```
  Uploading galata-segments -> galata-wire -> galata-broker -> galata-datawatch
  warning: aborting upload due to dry run
```

That is a topological order: the two crates with no sibling dependency first,
then the one needing `wire`, then the one needing all three.

**The advice you will find is older than this cargo.** Publishing crate by
crate in a shell loop, temporarily breaking a dependency to get the first one
out, or installing `cargo-workspaces` — all of it addresses a `cargo publish`
that could not take a workspace. This one can. Run the dry run and read the
order rather than imposing one:

```sh
cargo publish --workspace --dry-run
```

## Before the tag

```sh
./scripts/check-all.sh
```

`check-tarball-builds.sh` is the one that matters most here: it compiles every
crate **from its own tarball against its siblings' tarballs**, in default
features and in the configurations a stranger takes — `--no-default-features`,
which galata-markets and galata-margin start from, and the `--features <venue>` lines the README
advertises. Inside the workspace cargo prefers the path dependency, so a crate
can compile here while using a sibling change its published manifest does not
require. A crates.io version is permanent; that guard is the last chance to
find it.

### A changed broker table, proved on Linux

CI runs Linux and this machine is a Mac, so a change to the streams table or the
grants (`crates/galata-broker/src/{streams,grants}.rs`, and with them
`config/nats-authorization.conf`) is proved on Linux before it is pushed: on a
fresh clone, in a throwaway container nobody else uses, never in a running
service's. `add-paper-trading` did it on 2026-11-29, with the broker image's
`nats-server` (2.15.3) copied out of `nats:2.15.3-alpine` into `$BIN`:

```sh
git clone -q . "$CLONE"            # then apply the change under test to $CLONE
container run --rm --name proof-linux -c 4 -m 8G \
  --mount type=bind,source="$CLONE",target=/w,readonly \
  --mount type=bind,source="$BIN",target=/nb,readonly \
  --mount type=bind,source="$HOME/.cargo/registry",target=/hostreg,readonly \
  --mount type=bind,source="$HOME/.cargo/git",target=/hostgit,readonly \
  --mount type=bind,source="$PROOF",target=/p,readonly \
  --entrypoint /bin/bash rust:1.98.1-bookworm /p/proof.sh
```

where `proof.sh` copies `/w` and the cargo caches to `/tmp`, then, with
`PATH=/nb:$PATH` and `CARGO_HOME` on the copy:

1. `nats-server -t` on a config that includes `config/nats-authorization.conf`,
   with every `GALATA_BROKER_PASSWORD_*` it names set to a placeholder;
2. `scripts/check-grant-coverage.sh`;
3. `cargo test -p galata-broker --offline`, whose live tests start that
   `nats-server` with the generated table.

The 2026-11-29 run: the configuration was valid, coverage ok, and every broker
test passed (`paper_grants_live` 7, `streams_spec` 10, `streams_live` 2, the
other grant suites, and 44 unit tests).

`dynamic-watchlist-on-bus` proved its `WATCHLIST` bucket, `LISTINGS` stream
and their grants the same way on 2026-11-29, on a fresh clone of b0db1ad, in a
container named `proof-watchlist`. The configuration was valid, coverage ok,
and every broker test passed: `watchlist_grants_live` 7, `streams_spec` 10,
`streams_live` 2, `paper_grants_live` 7, `ledger_grants_live` 3,
`risk_grants_live` 2, and 44 unit tests.

`add-strategy-attribution` proved its `STRATEGIES` bucket and galata-markets'
write grant on it the same way on 2026-11-29, on a fresh clone of 1ee19c3, in a
container named `proof-attribution`. The configuration was valid, coverage ok,
and every broker test passed: `strategies_grants_live` 2, `streams_spec` 10,
`streams_live` 2, `watchlist_grants_live` 7, `paper_grants_live` 7,
`ledger_grants_live` 3, `risk_grants_live` 2, and 46 unit tests.

## The first publish needs a token

Trusted publishing cannot create a crate that does not exist yet. All four
names were new, so the first `cargo publish --workspace` authenticated with
`CARGO_REGISTRY_TOKEN`, and a trusted publisher takes over now that the names
exist — which is exactly the path galata-vault took for its own 0.1.0, recorded
in its `RELEASING.md`.

## What the dry run does not prove

It builds and verifies; it does not ask crates.io anything that matters. Name
availability, ownership, rate limits and whether a version already exists are
decided by the registry at upload, and no local check stands in for them.

## Version

All four are `0.1.0` and move together, from `[workspace.package]`. They are
one project with one record format between them: a `galata-wire` a reader can
pair with the wrong `galata-segments` is a bug this versioning exists to make
impossible.
