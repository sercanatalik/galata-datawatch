#!/usr/bin/env bash
#
# Prove the backup jobs against a real rest-server (add-state-backup, tasks
# 4.2 and 4.7), on this Mac, with nothing of the deployment's:
#
#   scripts/prove-backup-append-only.sh
#
# A throwaway rest-server, --append-only, in a container; a stand-in tree with
# a ledger record, a paper journal, a state folder, the machine's
# configuration, and a tape, tokens and broker.env that must never be backed
# up. galata-backup-image's galata-backup-run backs up `records`; then:
#
#   - its report says it succeeded and names the snapshot;
#   - the snapshot holds the record's folders and configuration, and no tape,
#     token or secrets file;
#   - `restic forget` from this Mac is refused, and the snapshot remains.
#
# Needs the images galata-backup-job:latest and restic/rest-server:0.14.0.
# Removes everything it made.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/container-tools.sh
source "$ROOT/scripts/lib/container-tools.sh"
tool="$(container_tool)"
JOB_IMAGE="${GALATA_BACKUP_JOB_IMAGE:-galata-backup-job:latest}"
REST_IMAGE="docker.io/restic/rest-server:0.14.0@sha256:d2aff06f47eb38637dff580c3e6bce4af98f386c396a25d32eb6727ec96214a5"
NAME="galata-prove-rest-$$"
fail=0
say() { echo "prove-backup-append-only: $1" >&2; fail=1; }

scratch="$(mktemp -d "${TMPDIR:-/tmp}/prove-backup.XXXXXX")"
cleanup() { "$tool" rm -f "$NAME" >/dev/null 2>&1 || true; rm -rf "$scratch"; }
trap cleanup EXIT

# The stand-in tree.
mkdir -p "$scratch/root/var"/{ledger,paper,state,tape,tokens,logs} "$scratch/root/var/archive/hl/2026-12-02" \
    "$scratch/status" "$scratch/rest"
echo record >"$scratch/root/var/ledger/r"
echo journal >"$scratch/root/var/paper/j"
echo '{"seq":1}' >"$scratch/root/var/state/algos.jsonl"
echo tape >"$scratch/root/var/tape/t"
echo token >"$scratch/root/var/tokens/x.gvt"
echo 'PASSWORD=x' >"$scratch/root/var/broker.env"
echo '[markets]' >"$scratch/root/var/datawatch.overlay.toml"
echo segment >"$scratch/root/var/archive/hl/2026-12-02/a.parquet"
chmod -R a+rX "$scratch/root"
chmod 777 "$scratch/status" "$scratch/rest"

# The rest-server, append-only, with one login.
"$tool" run --rm --cpus 1 --memory 256M -v "$scratch/rest:/data" --entrypoint htpasswd \
    "$REST_IMAGE" -B -b -c /data/.htpasswd records rest-secret >/dev/null 2>&1
"$tool" run --rm --cpus 1 --memory 256M -v "$scratch/rest:/data" --entrypoint htpasswd \
    "$REST_IMAGE" -B -b /data/.htpasswd market market-secret >/dev/null 2>&1
"$tool" run -d --name "$NAME" --cpus 1 --memory 256M -v "$scratch/rest:/data" \
    -e OPTIONS=--append-only "$REST_IMAGE" >/dev/null
address=""
for _ in $(seq 1 50); do
    address="$("$tool" inspect "$NAME" 2>/dev/null | python3 -c '
import json, sys, re
text = sys.stdin.read()
found = re.findall(r"(\d+\.\d+\.\d+\.\d+)/\d+", text)
print(found[0] if found else "")' || true)"
    [[ -n "$address" ]] && break
    sleep 0.2
done
[[ -n "$address" ]] || { say "the rest-server has no address"; exit 1; }
sleep 1

restic_env=(-e "RESTIC_REPOSITORY=rest:http://$address:8000/galata-records"
            -e RESTIC_PASSWORD=repo-secret
            -e RESTIC_REST_USERNAME=records -e RESTIC_REST_PASSWORD=rest-secret)
in_job() {
    "$tool" run --rm --cpus 1 --memory 512M "${restic_env[@]}" \
        --mount "type=bind,source=$scratch/root,target=/app,readonly" \
        -v "$scratch/status:/status" "$JOB_IMAGE" "$@"
}

in_job galata-backup-run records --root /app --status /status >/dev/null 2>&1 \
    || say "galata-backup-run records did not succeed: $(cat "$scratch/status/backup-records.json" 2>/dev/null)"
report="$(cat "$scratch/status/backup-records.json" 2>/dev/null || echo '{}')"
python3 -c '
import json, sys
r = json.loads(sys.argv[1])
assert r.get("last_success_micros") and r.get("snapshot"), r
assert r.get("last_failure") is None, r' "$report" || say "the report does not say it succeeded: $report"

listed="$(in_job restic ls latest 2>/dev/null || true)"
for want in /app/var/ledger/r /app/var/paper/j /app/var/state/algos.jsonl /app/var/datawatch.overlay.toml; do
    grep -qx "$want" <<<"$listed" || say "the snapshot lacks $want"
done
for never in /app/var/tape /app/var/tokens /app/var/broker.env /app/var/logs; do
    grep -q "^$never" <<<"$listed" && say "the snapshot holds $never, which is never backed up"
done

if in_job restic forget latest --prune >/dev/null 2>&1; then
    say "restic forget from this Mac was not refused"
fi
count="$(in_job restic snapshots --json 2>/dev/null | python3 -c 'import json,sys; print(len(json.load(sys.stdin)))' || echo 0)"
[[ "$count" == 1 ]] || say "the snapshot did not remain after the refused forget: $count snapshots"

# The archive, to its own repository under its own login.
"$tool" run --rm --cpus 1 --memory 512M \
    -e "RESTIC_REPOSITORY=rest:http://$address:8000/galata-market" -e RESTIC_PASSWORD=repo-secret \
    -e RESTIC_REST_USERNAME=market -e RESTIC_REST_PASSWORD=market-secret \
    --mount "type=bind,source=$scratch/root,target=/app,readonly" \
    -v "$scratch/status:/status" "$JOB_IMAGE" galata-backup-run market --root /app --status /status >/dev/null 2>&1 \
    || say "galata-backup-run market did not succeed: $(cat "$scratch/status/backup-market.json" 2>/dev/null)"

if (( fail )); then exit 1; fi
echo "prove-backup-append-only: ok — the archive backed up; records backed up without a tape, token or secrets file, and a forget from this Mac refused"
