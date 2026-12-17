# The state folder

galata-markets keeps **every change to the buckets it alone writes** (`ALGOS`,
`STRATEGIES`, `WATCHLIST`, and `EXEC`, the execution halts) in `var/state`, one JSON line per change, written
and synced **before** the bucket and before the client is answered
(`add-state-backup`). A change it cannot record is refused, and the bucket is
left as it was.

```text
var/state/algos.jsonl        each algo record's changes, never its token's digest
var/state/strategies.jsonl   each strategy override set or cleared
var/state/watchlist.jsonl    each watchlist entry added or removed
var/state/exec.jsonl         each execution account halted or resumed
var/state/algo-activity.jsonl   each algo's orders placed and refused, and its counters' increases
```

- **Owner-only, and never created**: `mkdir -m 700 var/state` before
  galata-markets' first start on a release that keeps it; a folder that is
  missing, or that others can read, refuses the start. `[markets] state`
  names another folder; the container is given `var/state`.
- **At each start**: files with no line are seeded from the buckets (each line
  marked `seeded`); buckets all empty while the files hold lines are rebuilt
  from them; a key the two disagree on is a health finding, and neither copy
  is overwritten.
- **After a rebuild no algo token is accepted**: the digest is never written,
  so each algo's token is replaced (`scripts/algo-token.sh <name>`, then its
  record's `token_sha256`), as the health finding says.
- A line with `aborted` names a change the bucket then refused; a rebuild
  leaves both out.

## Nothing is copied off this machine

Off-site backup is retired (`retire-offsite-backup`, 2026-12-17). **This
machine's disk is the only copy** of what cannot be fetched again: the ledger
record, the paper journal, `var/state`, the machine's configuration and the
capture archive. A lost disk loses them. The tape can still be rebuilt from
the archive, and the buckets from `var/state`, but only while this disk
holds them. Historical data is `galata-history`'s, in `~/marketdata`, and is
backed up by hand with `galata-history backup`.
