#!/usr/bin/env bash
#
# tailnet-up.sh starts a stopped Tailscale, and nothing else.
#
# Against a stub of Tailscale's command line, in each state it can be in: a
# tailnet that is up is left alone and said once; a stopped one is started,
# and said to be up only if it then is; one that needs a person to sign in is
# never "started"; one that does not answer is reported. `up` is run bare, as
# a real Tailscale with settings of its own refuses `up` with any flag. One
# that reports Running while its address does not answer, and galata-markets
# does on its container's address, is restarted; when galata-markets does not
# answer anywhere, the tailnet is not blamed. And the installer
# runs it as the `tailnet` service every ten minutes, from the watch template.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT

# The stub: its state is one line in $TS_STUB_DIR/state, its address the line
# in $TS_STUB_DIR/address; `up` and `down` are recorded. `up` with any flag is
# refused, as a Tailscale with settings that are not the defaults refuses it;
# bare, it makes it Running when $TS_STUB_DIR/up-works is there, and makes the
# tailnet address answer again when $TS_STUB_DIR/up-cures is there.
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
        if [[ $# -gt 1 ]]; then
            echo "Error: changing settings via 'tailscale up' requires mentioning all non-default flags" >&2
            exit 1
        fi
        if [[ -f "$dir/up-works" ]]; then
            echo Running > "$dir/state"
            [[ -f "$dir/up-cures" ]] && cat "$dir/address" >> "$dir/answering"
            exit 0
        fi
        echo "stub: not coming up" >&2; exit 1 ;;
    down)
        printf '%s\n' "$*" >> "$dir/downs"
        echo Stopped > "$dir/state"
        grep -v -x -F "$(cat "$dir/address")" "$dir/answering" > "$dir/answering.new" 2>/dev/null
        mv "$dir/answering.new" "$dir/answering" ;;
esac
STUB
chmod 755 "$T/tailscale"

# The container stub: galata-markets runs at 192.168.65.9 when
# $TS_STUB_DIR/markets-runs is there.
cat > "$T/container" <<'STUB'
#!/usr/bin/env bash
[[ "${1:-}" == inspect && -f "$TS_STUB_DIR/markets-runs" ]] || exit 1
echo '[{"status":{"state":"running","networks":[{"ipv4Address":"192.168.65.9/24"}]}}]'
STUB
chmod 755 "$T/container"

# The curl stub: a host answers when it is a line of $TS_STUB_DIR/answering.
cat > "$T/curl" <<'STUB'
#!/usr/bin/env bash
url="${*: -1}"; host="${url#http://}"; host="${host%%:*}"
if grep -q -x -F "$host" "$TS_STUB_DIR/answering" 2>/dev/null; then printf 200; else printf 000; exit 28; fi
STUB
chmod 755 "$T/curl"

# pass <state> <address>: one pass against the stub in that state; its output
# is in $T/out and its exit status is the function's.
pass() {
    printf '%s' "$1" > "$T/state"
    printf '%s' "$2" > "$T/address"
    env GALATA_TAILSCALE_BIN="$T/tailscale" TS_STUB_DIR="$T" \
        GALATA_CONTAINER_BIN="$T/container" GALATA_CURL_BIN="$T/curl" \
        GALATA_TAILNET_STATE_FILE="$T/status/tailnet-up.state" \
        "$ROOT/scripts/tailnet-up.sh" > "$T/out" 2>&1
}
ups() { [[ -f "$T/ups" ]] && wc -l < "$T/ups" | tr -d ' ' || echo 0; }
downs() { [[ -f "$T/downs" ]] && wc -l < "$T/downs" | tr -d ' ' || echo 0; }
fresh() { rm -f "$T/ups" "$T/downs" "$T/up-works" "$T/up-cures" "$T/markets-runs" "$T/answering"; rm -rf "$T/status"; }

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
[[ "$(cat "$T/ups" 2>/dev/null)" == up ]] \
    || problems+=("tailscale was started with flags ('$(cat "$T/ups" 2>/dev/null)'): a Tailscale with settings of its own refuses any")

# Stopped, and it does not come up: never reported as up.
fresh
if pass Stopped 100.64.0.7; then problems+=("a tailnet that did not come up passed"); fi
[[ "$(ups)" == 1 ]] || problems+=("a stopped tailnet that would not start was started $(ups) times, not once")
grep -q 'did not come up' "$T/out" || problems+=("a start that failed did not say so")
if grep -q 'up again' "$T/out"; then problems+=("a tailnet that did not come up was said to be up again"); fi

# Running, galata-markets answers on its own address and the tailnet address
# hangs: restarted, once, and said to be up again when that cures it.
fresh
touch "$T/up-works" "$T/up-cures" "$T/markets-runs"
printf '192.168.65.9\n' > "$T/answering"
pass Running 100.64.0.7 || problems+=("a tailnet address that did not answer, cured by a restart, failed the pass: $(cat "$T/out")")
[[ "$(downs)" == 1 && "$(ups)" == 1 ]] \
    || problems+=("a tailnet address that did not answer was not restarted once (down $(downs), up $(ups))")
grep -q 'does not answer' "$T/out" || problems+=("a restart for an address that did not answer was not said")
grep -q 'up again at 100.64.0.7' "$T/out" || problems+=("a restart that cured it was not said to")

# The same, and the restart does not cure it: reported, never said to be up.
fresh
touch "$T/up-works" "$T/markets-runs"
printf '192.168.65.9\n' > "$T/answering"
if pass Running 100.64.0.7; then problems+=("a restart that did not cure it passed"); fi
grep -q 'did not cure' "$T/out" || problems+=("a restart that did not cure it was not said to")

# Running and the tailnet address answers: no restart.
fresh
touch "$T/markets-runs"
printf '192.168.65.9\n100.64.0.7\n' > "$T/answering"
pass Running 100.64.0.7 || problems+=("a tailnet that answers failed the pass")
[[ "$(downs)" == 0 && "$(ups)" == 0 ]] || problems+=("a tailnet that answers was restarted")

# galata-markets answers nowhere: the tailnet is not blamed.
fresh
touch "$T/markets-runs"
pass Running 100.64.0.7 || problems+=("a pass with galata-markets answering nowhere failed")
[[ "$(downs)" == 0 ]] || problems+=("Tailscale was restarted when galata-markets answered on no address: that is not the tailnet's fault")

# galata-markets not running: nothing to ask, no restart.
fresh
pass Running 100.64.0.7 || problems+=("a pass with galata-markets stopped failed")
[[ "$(downs)" == 0 ]] || problems+=("Tailscale was restarted with galata-markets stopped")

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
echo "check-tailnet-up.sh: ok — a stopped Tailscale is started once with a bare \`up\`, one whose address does not answer while galata-markets does is restarted, any other state is left alone, and the installer runs it every ten minutes"
