#!/usr/bin/env bash
#
# Keep this Mac's tailnet up: start Tailscale when it is stopped, and restart
# it when it says it is running but its address does not answer.
#
#   tailnet-up.sh           one pass
#   tailnet-up.sh --check   say whether a pass could run, and start nothing
#
# **Why it exists.** Every service here answers on this Mac's tailnet address
# and reaches the others by it, and nothing is published elsewhere when the
# tailnet is down (scripts/lib/container-tools.sh, tailnet_address). So a
# Tailscale that is stopped takes the whole deployment off the air while each
# service still shows as running: on 2026-12-07 it was stopped for 68 minutes,
# galata-exec exited, and an algo with open positions could neither hear the
# market nor send a stop. `tailscale up` brought everything back within a
# minute, and nobody had run it.
#
# **What one pass does**, by what Tailscale reports (`BackendState`):
#
#   Running, with an address   nothing, unless the address does not answer
#                              (below): then `tailscale down` and `up`
#   Stopped                    `tailscale up`, then reports what it became
#   Starting, NoState          nothing: it is on its way up, or just launched
#   NeedsLogin and the like    nothing it can do: a person signs in. It says
#                              so and exits 1
#   no answer at all           the app is not running: it says so and exits 1
#
# **`tailscale up` is run bare, with no flag.** On a Mac whose Tailscale has
# settings that are not the defaults (routes accepted, an exit node
# advertised), `up` with any flag at all, `--timeout` included, is refused
# until every such setting is named again, and the set it then names can be
# refused too ("--exit-node-allow-lan-access can only be used with
# --exit-node", 2026-12-07). Bare, it keeps the settings. The time it may take
# is bounded here instead.
#
# **Running is not always up.** On 2026-12-07 Tailscale reported Running for
# minutes while nothing published on its address answered: galata-markets
# answered at once on its container's own address, and every connection to
# the tailnet address hung, so the live algo read no signals. `tailscale down`
# and `up` cured it. So a pass that finds Running asks galata-markets for
# /v1/health on both addresses: when its container answers and the tailnet
# address does not, twice, the tailnet is the fault and Tailscale is
# restarted. When galata-markets does not answer on its own address either,
# or is not running, nothing is learnt about the tailnet and nothing is done.
#
# It runs every ten minutes as the `tailnet` service
# (scripts/install-services.sh tailnet), so the tailnet is down for about ten
# minutes at most. **Someone who stops Tailscale on purpose** removes the
# service first (`install-services.sh --uninstall tailnet`), or it is started
# again at the next pass.
#
# **It says a line when the state changes, not at every pass**: the last state
# is kept in the status folder (tailnet-up.state), and a pass that finds the
# same state again is silent. A start is always a line.
#
# No secret is read and none is needed. Bash 3.2, as macOS ships.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/container-tools.sh
source "$ROOT/scripts/lib/container-tools.sh"

# How long, in seconds, `tailscale up` may take before it is given up on, for
# this pass.
UP_TIMEOUT="${GALATA_TAILNET_UP_TIMEOUT:-30}"
UP_TIMEOUT="${UP_TIMEOUT%s}"
# The service asked whether the tailnet address answers, and how long one ask
# may take, in seconds.
PROBE_CONTAINER="${GALATA_TAILNET_PROBE_CONTAINER:-galata-markets}"
PROBE_PORT="${GALATA_MARKETS_PORT:-8780}"
PROBE_WAIT="${GALATA_TAILNET_PROBE_WAIT:-10}"
CURL="${GALATA_CURL_BIN:-/usr/bin/curl}"
STATE_FILE="${GALATA_TAILNET_STATE_FILE:-$ROOT/var/status/tailnet-up.state}"

say() { printf '%s tailnet-up: %s\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$1"; }

# backend_state <tailscale>: what Tailscale reports, or nothing when it does
# not answer.
backend_state() {
    "$1" status --json 2>/dev/null </dev/null | awk -F'"' '/"BackendState"/ { print $4; exit }'
}

# address_of <tailscale>: its tailnet IPv4 address, or nothing.
address_of() {
    local address
    address="$("$1" ip -4 2>/dev/null </dev/null | head -1)"
    [[ "$address" =~ ^[0-9]+\.[0-9]+\.[0-9]+\.[0-9]+$ ]] && printf '%s' "$address"
    return 0
}

# within <seconds> <command...>: run it, and stop it if it takes longer. Its
# output is printed; its status is its own, or 124 when it was stopped. Bash
# 3.2 and macOS have no `timeout`.
within() {
    local limit="$1" out pid waited=0 code
    shift
    out="$(mktemp "${TMPDIR:-/tmp}/tailnet-up.XXXXXX")" || return 1
    "$@" > "$out" 2>&1 </dev/null &
    pid=$!
    while kill -0 "$pid" 2>/dev/null; do
        if (( waited >= limit )); then
            kill "$pid" 2>/dev/null
            wait "$pid" 2>/dev/null
            cat "$out"; rm -f "$out"
            echo "gave up after ${limit} s"
            return 124
        fi
        sleep 1
        waited=$((waited + 1))
    done
    wait "$pid"
    code=$?
    cat "$out"; rm -f "$out"
    return "$code"
}

# answers <host>: does galata-markets answer /v1/health there, in time?
answers() {
    local code
    code="$("$CURL" -s -o /dev/null -m "$PROBE_WAIT" -w '%{http_code}' \
        "http://$1:$PROBE_PORT/v1/health" 2>/dev/null </dev/null)"
    [[ "$code" =~ ^[1-5][0-9][0-9]$ ]]
}

# container_address: the probe container's own IPv4 address, when it runs;
# nothing otherwise.
container_address() {
    local ctool
    ctool="$(container_tool 2>/dev/null)" || return 0
    "$ctool" inspect "$PROBE_CONTAINER" 2>/dev/null </dev/null | python3 -c '
import json, sys
try:
    doc = json.load(sys.stdin)
except ValueError:
    sys.exit(0)
if isinstance(doc, list):
    doc = doc[0] if doc else None
status = (doc or {}).get("status") or {}
if status.get("state") != "running":
    sys.exit(0)
for net in status.get("networks") or []:
    address = (net.get("ipv4Address") or "").split("/")[0]
    if address:
        print(address)
        break
' 2>/dev/null
}

# unreachable <tailnet address>: is the tailnet the fault? Only when the
# container answers on its own address and the tailnet address does not, at
# two asks.
unreachable() {
    local own
    own="$(container_address)"
    [[ -n "$own" ]] || return 1
    answers "$own" || return 1
    answers "$1" && return 1
    answers "$own" || return 1
    answers "$1" && return 1
    return 0
}

# start <tailscale>: a bare `tailscale up`, bounded. Prints what it said.
start() {
    within "$UP_TIMEOUT" "$1" up
}

# changed <state>: whether this state differs from the last pass's, which it
# then replaces. A status folder that cannot be written makes every pass a
# change: a line too many, never one too few.
changed() {
    local last=""
    [[ -f "$STATE_FILE" ]] && last="$(cat "$STATE_FILE" 2>/dev/null)"
    mkdir -p "$(dirname "$STATE_FILE")" 2>/dev/null
    printf '%s\n' "$1" > "$STATE_FILE" 2>/dev/null || return 0
    [[ "$last" != "$1" ]]
}

ts="$(tailnet_tool 2>&1)" || {
    if [[ "${1:-}" == --check ]]; then echo "tailnet-up: REFUSED — $ts" >&2; else say "$ts"; fi
    exit 1
}

if [[ "${1:-}" == --check ]]; then
    echo "ready: $ts"
    exit 0
fi

state="$(backend_state "$ts")"
case "$state" in
    Running)
        address="$(address_of "$ts")"
        if [[ -n "$address" ]] && unreachable "$address"; then
            say "Tailscale reports 'Running' but $address does not answer while $PROBE_CONTAINER does on its own address: restarting Tailscale"
            said="$(within "$UP_TIMEOUT" "$ts" down)"
            said="$(start "$ts")"
            code=$?
            after="$(backend_state "$ts")"
            address="$(address_of "$ts")"
            if [[ "$after" == Running && -n "$address" ]] && ! unreachable "$address"; then
                changed "Running $address"
                say "the tailnet is up again at $address"
                exit 0
            fi
            changed "${after:-no answer} after a restart"
            say "the restart did not cure it: Tailscale reports '${after:-nothing}' (tailscale up exited $code${said:+: $said})"
            exit 1
        fi
        if [[ -n "$address" ]]; then
            changed "Running $address" && say "the tailnet is up at $address"
            exit 0
        fi
        changed "Running without an address" \
            && say "Tailscale is running and gave no tailnet address: waiting for it"
        exit 1
        ;;
    Stopped)
        say "the tailnet is down (Tailscale reports 'Stopped'): starting it"
        said="$(start "$ts")"
        code=$?
        after="$(backend_state "$ts")"
        address="$(address_of "$ts")"
        if [[ "$after" == Running && -n "$address" ]]; then
            changed "Running $address"
            say "the tailnet is up again at $address"
            exit 0
        fi
        changed "${after:-no answer} after a start"
        say "Tailscale did not come up: it reports '${after:-nothing}' (tailscale up exited $code${said:+: $said})"
        exit 1
        ;;
    Starting|NoState)
        changed "$state" && say "Tailscale reports '$state': waiting for it"
        exit 0
        ;;
    "")
        changed "no answer" \
            && say "Tailscale does not answer: its app is not running, and this does not launch it"
        exit 1
        ;;
    *)
        changed "$state" \
            && say "Tailscale reports '$state': a person has to sign this Mac in; nothing here can"
        exit 1
        ;;
esac
