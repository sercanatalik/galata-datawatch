#!/usr/bin/env bash
#
# boot-report.sh waits for every kept-alive com.galata.* job and says which
# did not come back, and why (unattended-restart, design D5).
#
# Against a stub launchctl and sysctl, an agents folder and a status folder
# of the test's own:
#   - every job running: took_s is set and nothing is missing;
#   - a job that comes up while it waits: took_s counts the wait;
#   - a job refused past the bound: named, with its start record's reason;
#   - a job with no start record: launchd's last exit status;
#   - a job whose plist does not keep it alive, or that is not loaded, is not
#     waited for;
#   - the report is schema 1, names the boot by kern.boottime, and carries the
#     HOST settings.
# And the installer runs it once per session.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
mkdir -p "$T/agents" "$T/status" "$T/data"

# launchctl list: one line per file in $T/jobs/<label>, holding "<pid>\t<exit>".
# A job with $T/up-after/<label> holding N is down for its first N listings.
cat > "$T/launchctl" <<'STUB'
#!/usr/bin/env bash
[[ "${1:-}" == list ]] || exit 0
printf 'PID\tStatus\tLabel\n'
for f in "$BR_STUB/jobs"/*; do
    [[ -f "$f" ]] || continue
    label="$(basename "$f")"
    line="$(cat "$f")"
    if [[ -f "$BR_STUB/up-after/$label" ]]; then
        n="$(cat "$BR_STUB/up-after/$label")"
        if (( n > 0 )); then
            echo $((n - 1)) > "$BR_STUB/up-after/$label"
            line=$'-\t2'
        fi
    fi
    printf '%s\t%s\n' "$line" "$label"
done
STUB
cat > "$T/sysctl" <<'STUB'
#!/usr/bin/env bash
echo "{ sec = 1797167728, usec = 12 } Sun Dec 13 13:15:28 2026"
STUB
chmod 755 "$T/launchctl" "$T/sysctl"

plist() {  # plist <label> <keepalive true|false>
    cat > "$T/agents/$1.plist" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict><key>Label</key><string>$1</string><key>KeepAlive</key><$2/></dict></plist>
EOF
}
job() { mkdir -p "$T/jobs"; printf '%s\t%s' "$2" "$3" > "$T/jobs/$1"; }  # job <label> <pid|-> <exit>
fresh() { rm -rf "$T/jobs" "$T/up-after" "$T/agents"/* "$T/status"/* "$T/data/boot-report.json"; mkdir -p "$T/jobs" "$T/up-after"; }

report() {  # report: run it, bound 3 s, asking every second
    env GALATA_LAUNCHCTL_BIN="$T/launchctl" GALATA_SYSCTL_BIN="$T/sysctl" BR_STUB="$T" \
        GALATA_AGENTS_DIR="$T/agents" GALATA_STATUS_DIR="$T/status" GALATA_WATCHER_DATA="$T/data" \
        GALATA_BOOT_REPORT_BOUND=3 GALATA_BOOT_REPORT_EVERY=1 \
        "$ROOT/scripts/boot-report.sh" > "$T/out" 2>&1
}
field() { python3 -c 'import json,sys; v=json.load(open(sys.argv[1])); exec("print(json.dumps("+sys.argv[2]+"))")' "$T/data/boot-report.json" "$1"; }

problems=()

# Every job running; one not kept alive and stopped, one kept alive and not loaded.
fresh
plist com.galata.nats true; job com.galata.nats 101 0
plist com.galata.watcher.lane true; job com.galata.watcher.lane 102 0
plist com.galata.backup.records false; job com.galata.backup.records - 0
plist com.galata.old true
report || problems+=("a report with every job running failed: $(cat "$T/out")")
[[ "$(field 'v["schema"]')" == 1 ]] || problems+=("the report is not schema 1")
[[ "$(field 'v["boot_ms"]')" == 1797167728000 ]] || problems+=("the boot is not named by kern.boottime: $(field 'v["boot_ms"]')")
# Whole seconds from the start: a run that crosses a second's edge reads 1.
[[ "$(field 'v["took_s"]')" =~ ^[01]$ ]] || problems+=("every job running did not give took_s 0 or 1: $(field 'v["took_s"]')")
[[ "$(field 'v["jobs"]')" == 2 ]] || problems+=("it waited for $(field 'v["jobs"]') jobs, not the 2 loaded and kept alive")
[[ "$(field 'v["missing"]')" == "[]" ]] || problems+=("every job running still listed: $(field 'v["missing"]')")
[[ "$(field '[h["name"] for h in v["host"]]')" == *"automatic login"* ]] || problems+=("the report does not carry the HOST settings")

# A job that comes up while it waits.
fresh
plist com.galata.markets true; job com.galata.markets 201 0
echo 2 > "$T/up-after/com.galata.markets"
report || problems+=("a report with a late job failed: $(cat "$T/out")")
took="$(field 'v["took_s"]')"
[[ "$took" =~ ^[0-9]+$ ]] && (( took >= 1 )) || problems+=("a job that came up late gave took_s $took, not the wait")
[[ "$(field 'v["missing"]')" == "[]" ]] || problems+=("a job that came up late was listed as missing")

# Past the bound: one refused, with a start record; one with none.
fresh
plist com.galata.capture.hyperliquid true; job com.galata.capture.hyperliquid - 2
plist com.galata.mcp true; job com.galata.mcp - 78
plist com.galata.nats true; job com.galata.nats 101 0
python3 "$ROOT/scripts/lib/start_record.py" "$T/status" capture:hyperliquid refused "the vault did not answer at http://127.0.0.1:8750"
report || problems+=("a report past the bound failed instead of writing: $(cat "$T/out")")
[[ "$(field 'v["took_s"]')" == null ]] || problems+=("a report past the bound gave took_s $(field 'v["took_s"]'), not null")
[[ "$(field '[m["label"] for m in v["missing"]]')" == '["com.galata.capture.hyperliquid", "com.galata.mcp"]' ]] \
    || problems+=("past the bound, missing was $(field '[m["label"] for m in v["missing"]]')")
[[ "$(field 'v["missing"][0]["reason"]')" == *"refused: the vault did not answer"* ]] \
    || problems+=("a refused job did not carry its start record's reason: $(field 'v["missing"][0]["reason"]')")
[[ "$(field 'v["missing"][1]["reason"]')" == *"last exit 78"* ]] \
    || problems+=("a job with no start record did not carry launchd's last exit: $(field 'v["missing"][1]["reason"]')")
grep -q 'not running: com.galata.capture.hyperliquid' "$T/out" || problems+=("the log line does not name what is missing")

# --check waits for nothing and writes nothing.
fresh
env GALATA_LAUNCHCTL_BIN="$T/launchctl" GALATA_WATCHER_DATA="$T/data" "$ROOT/scripts/boot-report.sh" --check > "$T/out" 2>&1 \
    || problems+=("--check failed: $(cat "$T/out")")
[[ ! -f "$T/data/boot-report.json" ]] || problems+=("--check wrote a report")
if env GALATA_LAUNCHCTL_BIN="$T/launchctl" GALATA_WATCHER_DATA="$T/absent" "$ROOT/scripts/boot-report.sh" --check > "$T/out" 2>&1; then
    problems+=("--check passed with no watcher data directory")
fi

# The installer: once per session.
grep -q 'boot-report) echo boot-report.sh' scripts/install-services.sh || problems+=("the installer does not map boot-report to its script")
grep -q 'com.galata.boot-report|' scripts/install-services.sh || problems+=("--status does not count com.galata.boot-report as managed")

if (( ${#problems[@]} )); then
    printf 'check-boot-report.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-boot-report.sh: ok — every kept-alive job is waited for to the bound, each missing one is named with its refusal or launchd's exit, and the report names the boot and the HOST settings"
