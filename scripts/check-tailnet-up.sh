#!/usr/bin/env bash
#
# tailnet-up.sh starts a stopped Tailscale, and nothing else.
#
# Against a stub of Tailscale's command line, in each state it can be in: a
# tailnet that is up is left alone and said once; a stopped one is started,
# and said to be up only if it then is; one that needs a person to sign in is
# never "started"; one that does not answer is reported. And the installer
# runs it as the `tailnet` service every ten minutes, from the watch template.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT

# The stub: its state is one line in $TS_STUB_DIR/state, its address the line
# in $TS_STUB_DIR/address; `up` is recorded, and makes it Running when
# $TS_STUB_DIR/up-works is there.
cat > "$T/tailscale" <<'STUB'
#!/usr/bin/env bash
dir="$TS_STUB_DIR"
case "${1:-}" in
    status)
        state="$(cat "$dir/state" 2>/dev/null)"
        [[ -n "$state" ]] || exit 1
        printf '{\n  "BackendState": "%s"\n}\n' "$state" ;;
    ip) cat "$dir/address" 2>/dev/null ;;
    up)
        printf '%s\n' "$*" >> "$dir/ups"
        if [[ -f "$dir/up-works" ]]; then echo Running > "$dir/state"; exit 0; fi
        echo "stub: not coming up" >&2; exit 1 ;;
esac
STUB
chmod 755 "$T/tailscale"

# pass <state> <address>: one pass against the stub in that state; its output
# is in $T/out and its exit status is the function's.
pass() {
    printf '%s' "$1" > "$T/state"
    printf '%s' "$2" > "$T/address"
    env GALATA_TAILSCALE_BIN="$T/tailscale" TS_STUB_DIR="$T" \
        GALATA_TAILNET_STATE_FILE="$T/status/tailnet-up.state" \
        "$ROOT/scripts/tailnet-up.sh" > "$T/out" 2>&1
}
ups() { [[ -f "$T/ups" ]] && wc -l < "$T/ups" | tr -d ' ' || echo 0; }
fresh() { rm -f "$T/ups" "$T/up-works"; rm -rf "$T/status"; }

problems=()

# Up: left alone, said once and then silent.
fresh
pass Running 100.64.0.7 || problems+=("a tailnet that is up failed the pass")
[[ "$(ups)" == 0 ]] || problems+=("a tailnet that is up was started")
grep -q 'up at 100.64.0.7' "$T/out" || problems+=("the first pass on a tailnet that is up did not say so")
pass Running 100.64.0.7 || problems+=("a tailnet that is up failed its second pass")
[[ ! -s "$T/out" ]] || problems+=("a pass that found the same state again said a line: $(head -1 "$T/out")")

# Stopped, and it comes up: started once, and said to be up again.
fresh
touch "$T/up-works"
pass Stopped 100.64.0.7 || problems+=("a stopped tailnet that came up failed the pass")
[[ "$(ups)" == 1 ]] || problems+=("a stopped tailnet was started $(ups) times, not once")
grep -q "starting it" "$T/out" || problems+=("a start was not said")
grep -q 'up again at 100.64.0.7' "$T/out" || problems+=("a tailnet that came up was not said to be up again")

# Stopped, and it does not come up: never reported as up.
fresh
if pass Stopped 100.64.0.7; then problems+=("a tailnet that did not come up passed"); fi
[[ "$(ups)" == 1 ]] || problems+=("a stopped tailnet that would not start was started $(ups) times, not once")
grep -q 'did not come up' "$T/out" || problems+=("a start that failed did not say so")
if grep -q 'up again' "$T/out"; then problems+=("a tailnet that did not come up was said to be up again"); fi

# Running with no address: not up, and not something a start fixes.
fresh
if pass Running ""; then problems+=("a running Tailscale with no address passed"); fi
[[ "$(ups)" == 0 ]] || problems+=("a running Tailscale with no address was started")

# Needs a person: never started.
fresh
if pass NeedsLogin ""; then problems+=("a logged-out Tailscale passed"); fi
[[ "$(ups)" == 0 ]] || problems+=("a logged-out Tailscale was started: a person signs in, nothing here can")
grep -q 'sign this Mac in' "$T/out" || problems+=("a logged-out Tailscale was not said to need a person")

# On its way up: waited for, not started again.
fresh
pass Starting "" || problems+=("a Tailscale that is starting failed the pass")
[[ "$(ups)" == 0 ]] || problems+=("a Tailscale that is starting was started again")

# No answer: reported, not started.
fresh
if pass "" ""; then problems+=("a Tailscale that does not answer passed"); fi
[[ "$(ups)" == 0 ]] || problems+=("a Tailscale that does not answer was started")
grep -q 'does not answer' "$T/out" || problems+=("a Tailscale that does not answer was not reported")

# --check starts nothing.
fresh
printf 'Stopped' > "$T/state"
env GALATA_TAILSCALE_BIN="$T/tailscale" TS_STUB_DIR="$T" "$ROOT/scripts/tailnet-up.sh" --check > "$T/out" 2>&1 \
    || problems+=("--check failed with a Tailscale command line present")
grep -q '^ready: ' "$T/out" || problems+=("--check did not say ready")
[[ "$(ups)" == 0 ]] || problems+=("--check started Tailscale")

# The installer: the service by its name, every ten minutes, from the watch
# template, which runs at load and at an interval and keeps nothing alive.
installer="$ROOT/scripts/install-services.sh"
template="$ROOT/deploy/launchd/com.galata.watch.plist.in"
grep -q '^TAILNET_EVERY=600$' "$installer" || problems+=("the installer does not run the tailnet watch every 600 s")
grep -q 'tailnet) service=tailnet' "$installer" || problems+=("the installer does not know the tailnet service")
grep -q 'com.galata.tailnet) managed=yes' "$installer" \
    || grep -q '|com.galata.tailnet) managed=yes' "$installer" \
    || problems+=("--status does not count com.galata.tailnet as managed")
[[ -f "$template" ]] || problems+=("no watch template at deploy/launchd/com.galata.watch.plist.in")
if [[ -f "$template" ]]; then
    grep -q '<key>StartInterval</key>' "$template" || problems+=("the watch template states no StartInterval")
    grep -q '@INTERVAL@' "$template" || problems+=("the watch template does not take its interval from the installer")
    grep -q '<key>RunAtLoad</key>' "$template" || problems+=("the watch template does not run when loaded")
    if grep -q '<key>KeepAlive</key>' "$template"; then
        problems+=("the watch template keeps its script alive: a pass that exits is restarted at once, not at the interval")
    fi
    if grep -q '<string>.*run-service.sh' "$template"; then
        problems+=("the watch template runs run-service.sh: a watch reads no secret and starts no container")
    fi
fi

if (( ${#problems[@]} )); then
    printf 'check-tailnet-up.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-tailnet-up.sh: ok — a stopped Tailscale is started once and reported as it then is, any other state is left alone, and the installer runs it every ten minutes"
