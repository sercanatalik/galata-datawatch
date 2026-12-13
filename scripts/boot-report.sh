#!/usr/bin/env bash
#
# Say whether the deployment came back after this session started
# (unattended-restart, design D5).
#
#   boot-report.sh           wait for the long-running jobs, then write the report
#   boot-report.sh --check   could it write one? starts nothing, waits for nothing
#
# **What it waits for.** Every loaded `com.galata.*` LaunchAgent whose plist
# keeps it alive (`KeepAlive`), this installer's or not: the watcher's and
# galata-mcp's count too, since a deployment without them is not back. It
# asks launchctl every GALATA_BOOT_REPORT_EVERY seconds (10) until all of them
# are running, or GALATA_BOOT_REPORT_BOUND seconds (300, the spec's bound)
# have passed.
#
# **What it writes**: `boot-report.json` in the watcher's data directory
# (GALATA_WATCHER_DATA, default ../galata-watcher/var/data), replaced whole,
# for the watcher's host poller to send once per boot (galata-watcher,
# host.rs). Schema 1:
#
#   boot_ms        when this Mac booted (kern.boottime); the boot's identity
#   started_ms     when this report began waiting (about the session's start)
#   written_ms     when it was written
#   took_s         seconds from started_ms until every job ran; null if not
#   jobs           how many jobs it waited for
#   missing        [{label, reason}] for each job not running at the bound:
#                  the last refusal from its start record, or launchd's last
#                  exit status
#   host           [{name, ok, verdict}] from scripts/lib/host-state.sh
#
# It holds no credential and sends nothing itself: the watcher's lane is
# what delivers. Installed by scripts/install-services.sh as `boot-report`,
# once per session.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/host-state.sh
source "$ROOT/scripts/lib/host-state.sh"
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/sbin:/usr/bin:/bin"

LAUNCHCTL="${GALATA_LAUNCHCTL_BIN:-/bin/launchctl}"
SYSCTL="${GALATA_SYSCTL_BIN:-/usr/sbin/sysctl}"
AGENTS="${GALATA_AGENTS_DIR:-$HOME/Library/LaunchAgents}"
STATUS="${GALATA_STATUS_DIR:-$ROOT/var/status}"
DATA="${GALATA_WATCHER_DATA:-$ROOT/../galata-watcher/var/data}"
BOUND="${GALATA_BOOT_REPORT_BOUND:-300}"
EVERY="${GALATA_BOOT_REPORT_EVERY:-10}"

me="boot-report"
refuse() { echo "$me: REFUSED — $1" >&2; exit 1; }

CHECK=0
[[ "${1:-}" == --check ]] && CHECK=1

[[ -x "$LAUNCHCTL" ]] || refuse "no launchctl at $LAUNCHCTL"
[[ -d "$DATA" ]] || refuse "no watcher data directory at $DATA — check out galata-watcher beside this repository, or set GALATA_WATCHER_DATA"
[[ -w "$DATA" ]] || refuse "the watcher data directory $DATA is not writable"
DATA="$(cd "$DATA" && pwd)"

if (( CHECK )); then
    echo "ready: a report waits up to ${BOUND}s for every kept-alive com.galata.* job, then goes to $DATA/boot-report.json"
    exit 0
fi

now_ms() { python3 -c 'import time; print(time.time_ns() // 1_000_000)'; }
started_ms="$(now_ms)"
started_s=$SECONDS

# kern.boottime reads `{ sec = 1797150000, usec = 0 } Sun Dec 13 ...`.
boot_s="$("$SYSCTL" -n kern.boottime 2>/dev/null | sed -n 's/.*sec = \([0-9][0-9]*\),.*/\1/p' | head -1)"
[[ -n "$boot_s" ]] || refuse "could not read kern.boottime"

# The jobs to wait for: loaded, and kept alive by their plist.
kept_alive() {
    local plist label
    for plist in "$AGENTS"/com.galata.*.plist; do
        [[ -f "$plist" ]] || continue
        label="$(basename "$plist" .plist)"
        # KeepAlive set to true alone, read with Python's plistlib: plutil is
        # macOS's, and the guard runs on Linux too.
        [[ "$(python3 -c 'import plistlib, sys
try:
    print(plistlib.load(open(sys.argv[1], "rb")).get("KeepAlive") is True)
except Exception:
    print(False)' "$plist" 2>/dev/null)" == True ]] || continue
        printf '%s\n' "$label"
    done
}
# "<pid or -><TAB><last exit><TAB><label>" for each com.galata.* job loaded.
listing() { "$LAUNCHCTL" list 2>/dev/null | awk -F'\t' '$3 ~ /^com\.galata\./'; }

jobs=()
loaded="$(listing)"
while IFS= read -r label; do
    [[ -n "$label" ]] || continue
    awk -F'\t' -v l="$label" '$3 == l { found = 1 } END { exit !found }' <<<"$loaded" && jobs+=("$label")
done < <(kept_alive)

# not_running: the jobs of $jobs with no pid now, one per line.
not_running() {
    local now label
    now="$(listing)"
    for label in "${jobs[@]+"${jobs[@]}"}"; do
        awk -F'\t' -v l="$label" '$3 == l && $1 != "-" { up = 1 } END { exit !up }' <<<"$now" || printf '%s\n' "$label"
    done
}

took=""
while :; do
    missing="$(not_running)"
    if [[ -z "$missing" ]]; then
        took=$((SECONDS - started_s))
        break
    fi
    (( SECONDS - started_s >= BOUND )) && break
    sleep "$EVERY"
done

# reason <label>: why a job is not running. The launcher's own start record
# says it best (scripts/lib/start_record.py); a job with none — the watcher's,
# galata-mcp — has launchd's last exit status.
reason() {
    local label="$1" name record exit_status
    name="${label#com.galata.}"
    case "$name" in
        capture.*|ledger.*|algo.*|exec.*|exec-guard.*|backup.*) name="${name/./-}" ;;
    esac
    record="$STATUS/service-$name.json"
    if [[ -f "$record" ]] && said="$(python3 - "$record" <<'PY' 2>/dev/null
import json, sys
starts = json.load(open(sys.argv[1])).get("starts") or []
if starts:
    last = starts[-1]
    if last.get("outcome") == "refused":
        print("refused: " + (last.get("reason") or "no reason given"))
    else:
        print("started, then exited")
PY
)" && [[ -n "$said" ]]; then
        printf '%s' "$said"
        return
    fi
    exit_status="$(listing | awk -F'\t' -v l="$label" '$3 == l { print $2; exit }')"
    if [[ -z "$exit_status" ]]; then
        printf 'no longer loaded'
    else
        printf 'not running (launchd last exit %s)' "$exit_status"
    fi
}

missing_tsv=""
while IFS= read -r label; do
    [[ -n "$label" ]] || continue
    missing_tsv+="$label"$'\t'"$(reason "$label" | tr '\t\n' '  ')"$'\n'
done <<<"$missing"

host_tsv="$(host_state 2>/dev/null || true)"

tmp="$DATA/.boot-report.json.tmp"
BR_MISSING="$missing_tsv" BR_HOST="$host_tsv" \
    python3 - "$tmp" "$boot_s" "$started_ms" "$(now_ms)" "${took:-null}" "${#jobs[@]}" <<'PY'
import json, os, sys
out, boot_s, started_ms, written_ms, took, jobs = sys.argv[1:7]
missing = [dict(zip(("label", "reason"), l.split("\t", 1))) for l in os.environ["BR_MISSING"].splitlines() if l]
host = []
for l in os.environ["BR_HOST"].splitlines():
    if "\t" not in l:
        continue
    name, verdict = l.split("\t", 1)
    host.append({"name": name, "ok": verdict.startswith("ok:"), "verdict": verdict.split(": ", 1)[-1]})
json.dump({
    "schema": 1,
    "boot_ms": int(boot_s) * 1000,
    "started_ms": int(started_ms),
    "written_ms": int(written_ms),
    "took_s": None if took == "null" else int(took),
    "jobs": int(jobs),
    "missing": missing,
    "host": host,
}, open(out, "w"), indent=2)
PY
mv "$tmp" "$DATA/boot-report.json"

if [[ -n "$took" ]]; then
    echo "$me: $(date '+%Y-%m-%d %H:%M:%S') all ${#jobs[@]} kept-alive jobs running after ${took}s"
else
    echo "$me: $(date '+%Y-%m-%d %H:%M:%S') after ${BOUND}s, not running: $(tr '\n' ' ' <<<"$missing")"
fi
