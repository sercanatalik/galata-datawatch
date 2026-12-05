# The state folder and backups

## The state folder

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

## Backups

What cannot be fetched again is kept on the backup host, a NAS on the
tailnet (`add-state-backup`; its setup is `deploy/nas/README.md`):

| What | Where | When |
|---|---|---|
| the ledger record, the paper journal, `var/state`, this machine's configuration | restic repository `galata-records` | hourly at :05 |
| the capture archive | restic repository `galata-market` | hourly at :35 |
| galata-research's reference store, where `var/backup.toml` names it | `galata-market`, tagged `reference` | daily at 04:50 |
| every change to `ALGOS`, `STRATEGIES`, `WATCHLIST`, `EXEC` and `ALGO_CHANGES` | the NAS's `state/` folder, by galata-backup | within a minute |
| a restore of both repositories, used | `var/status/restore-test.json` | Sundays at 03:10 |

- **Encrypted here, append-only there.** restic encrypts on this Mac; the
  NAS's rest-server takes new snapshots and refuses every delete from here.
  Nothing is pruned: each report states its repository's size.
- **Never backed up**: a tape (rebuilt from the archive), the logs, a token,
  `broker.env`.
- **Setup on this Mac**, once the NAS is up: `var/backup.toml` names its
  rest-server (`rest = "http://<nas>:8100"`, and `reference = "<path>"` for
  the reference store); `gv set` the repositories' password
  (`GALATA_BACKUP_RESTIC_PASSWORD`) and the two rest-server logins
  (`GALATA_BACKUP_REST_RECORDS`, `GALATA_BACKUP_REST_MARKET`); **write the
  repositories' password into the recovery kit**, because without it no backup
  can be read; then `scripts/build-images.sh backup-job`,
  `scripts/mint-service-tokens.sh`, and `scripts/install-services.sh
  backup:records backup:market backup:restore-test`.
- **Watched by health**: `backup:<repo>/stale` (no success within twice the
  cadence plus an hour), `backup:copy/behind/<stream>` (a change unacknowledged
  for ten minutes, once the NAS has read at all: until then it is not deployed) and `backup:restore-test/failed` or `/stale`.
- **The restore test reads the restored ledger record in bounded pieces.**
  It decodes every row of every segment, at most 8 MiB at a time
  (`galata_segments::stream_segment`), so the memory it needs does not follow
  the record's largest segment. A segment that fails part-way fails the step,
  by its number, as one that does not open does.
- **An archive run that a compaction overlapped fails**, naming it, and the
  next hour's run is the retry: a lock is not seen across containers, so the
  run compares the archive's files before and after instead.

### Restoring this Mac from the backup host

On a Mac with this checkout, its images built (`scripts/build-images.sh
backup-job`), the tailnet up, and **every galata service stopped**
(`scripts/install-services.sh --uninstall <each>`):

1. **The records.** The repositories' password is in the vault or the recovery
   kit; the `records` login in the vault. Typed, never on a command line:

   ```sh
   read -rs -p 'repository password: ' P; echo
   read -rs -p 'records login: ' R; echo
   mkdir -p var/restore
   printf 'RESTIC_PASSWORD=%s\nRESTIC_REST_PASSWORD=%s\n' "$P" "$R" | \
     container run --rm -i --cpus 2 --memory 2G \
       -e RESTIC_REPOSITORY=rest:http://<nas>:8100/galata-records \
       -e RESTIC_REST_USERNAME=records -v "$PWD/var/restore:/restore" \
       galata-backup-job:latest \
       with-secrets RESTIC_PASSWORD RESTIC_REST_PASSWORD -- \
       restic restore latest --tag records --target /restore
   unset P R
   ```

   The snapshot's paths are the job's own (`/app/var/...`), so the restored
   tree is `var/restore/app/var/`. Move each folder into place, never over a
   folder that holds anything:

   ```sh
   for d in ledger paper state; do
     [ -e "var/$d" ] && { echo "var/$d exists: move it aside first"; break; }
     mv "var/restore/app/var/$d" "var/$d"
   done
   chmod 700 var/state
   ```

   Then the configuration files the snapshot holds
   (`datawatch.overlay.toml`, `containers.conf`, `algos.image`,
   `backup.toml`, `reference.local.toml`), each where it is missing.
2. **The archive**, the same way from `galata-market` with the `market`
   login and `--tag market` (all of it: hundreds of GB take hours), into
   `var/restore-market`, then `mv var/restore-market/app/var/archive
   var/archive`. The tape is rebuilt from it by the jobs lane
   (`rebuild-one-day`, or `galata-tape-rebuild <venue> <from> <to>`).
3. **The broker.** Start `nats` on an empty volume, then `markets`: it
   rebuilds `ALGOS`, `STRATEGIES`, `WATCHLIST` and `EXEC` from `var/state` and says
   so (`markets/state-rebuilt`). **Replace every algo's token**
   (`scripts/algo-token.sh <name>`): no token's digest is backed up.
4. **The last hour.** The hourly snapshot can be up to an hour behind; the
   NAS's `state/kv_*.jsonl` holds every change since, each with its time.
   Compare its newest lines with `var/state`'s, and make any change it holds
   that `var/state` lacks again through galata-markets.
5. `rm -rf var/restore var/restore-market`, then install the services again.
