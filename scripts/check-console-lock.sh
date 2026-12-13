#!/usr/bin/env bash
#
# console-lock.sh locks the console only through a setting that makes it a
# lock, and says when it cannot (unattended-restart, design D2).
#
# Against stubs of sysadminctl and pmset: with screen lock `immediate`, a pass
# sleeps the display once and --check says ready; with any other setting,
# --check refuses and names the command that fixes it, and a pass still
# sleeps the display but warns. --check never sleeps the display. And the
# installer runs it once per session, from the once template, which keeps
# nothing alive and repeats at no interval.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT

# sysadminctl reports the delay in $CL_STUB_DIR/lock, on standard error after
# a timestamp, as the real one does.
cat > "$T/sysadminctl" <<'STUB'
#!/usr/bin/env bash
echo "2026-12-13 16:09:30.457 sysadminctl[1:2] screenLock delay is $(cat "$CL_STUB_DIR/lock")" >&2
STUB
cat > "$T/pmset" <<'STUB'
#!/usr/bin/env bash
printf '%s\n' "$*" >> "$CL_STUB_DIR/sleeps"
STUB
chmod 755 "$T/sysadminctl" "$T/pmset"

pass() {  # pass <lock> [--check]
    printf '%s' "$1" > "$T/lock"; shift
    env GALATA_SYSADMINCTL_BIN="$T/sysadminctl" GALATA_PMSET_BIN="$T/pmset" \
        GALATA_CONSOLE_LOCK_DELAY=0 CL_STUB_DIR="$T" \
        "$ROOT/scripts/console-lock.sh" "$@" > "$T/out" 2>&1
}
sleeps() { [[ -f "$T/sleeps" ]] && wc -l < "$T/sleeps" | tr -d ' ' || echo 0; }
fresh() { rm -f "$T/sleeps"; }

problems=()

# Immediate: --check ready and starts nothing; a pass sleeps the display once.
fresh
pass immediate --check || problems+=("--check refused with screen lock immediate: $(cat "$T/out")")
grep -q '^ready: ' "$T/out" || problems+=("--check did not say ready")
[[ "$(sleeps)" == 0 ]] || problems+=("--check put the display to sleep")
pass immediate || problems+=("a pass with screen lock immediate failed: $(cat "$T/out")")
[[ "$(sleeps)" == 1 ]] || problems+=("a pass slept the display $(sleeps) times, not once")
grep -qx 'displaysleepnow' "$T/sleeps" 2>/dev/null || problems+=("a pass did not run pmset displaysleepnow")
if grep -q WARNING "$T/out"; then problems+=("a pass with screen lock immediate warned"); fi

# Not immediate: --check refuses and names the fix; a pass warns and sleeps.
fresh
if pass "5 seconds" --check; then problems+=("--check passed with a screen lock of 5 seconds"); fi
grep -q 'sysadminctl -screenLock immediate' "$T/out" || problems+=("a refusal did not name the command that fixes it")
pass off || problems+=("a pass with screen lock off failed instead of warning")
grep -q WARNING "$T/out" || problems+=("a pass with screen lock off did not warn")
[[ "$(sleeps)" == 1 ]] || problems+=("a pass with screen lock off did not sleep the display")

# The installer: once per session, from a template with no interval and no
# KeepAlive.
installer="$ROOT/scripts/install-services.sh"
template="$ROOT/deploy/launchd/com.galata.once.plist.in"
grep -q 'console-lock) echo console-lock.sh' "$installer" || problems+=("the installer does not map console-lock to its script")
grep -q 'com.galata.console-lock|' "$installer" || problems+=("--status does not count com.galata.console-lock as managed")
[[ -f "$template" ]] || problems+=("no once template at deploy/launchd/com.galata.once.plist.in")
if [[ -f "$template" ]]; then
    grep -q '<key>RunAtLoad</key>' "$template" || problems+=("the once template does not run when loaded")
    if grep -q '<key>KeepAlive</key>' "$template"; then problems+=("the once template keeps its script alive"); fi
    if grep -q '<key>StartInterval</key>' "$template"; then problems+=("the once template repeats at an interval"); fi
fi

if (( ${#problems[@]} )); then
    printf 'check-console-lock.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-console-lock.sh: ok — the display is slept once per session, --check refuses unless screen lock is immediate and names the fix, and the installer runs it once at login"
