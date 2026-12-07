#!/usr/bin/env bash
#
# Keep this Mac's tailnet up: start Tailscale when it is stopped.
#
#   tailnet-up.sh           one pass: start it if it is stopped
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
#   Running, with an address   nothing
#   Stopped                    `tailscale up`, then reports what it became
#   Starting, NoState          nothing: it is on its way up, or just launched
#   NeedsLogin and the like    nothing it can do: a person signs in. It says
#                              so and exits 1
#   no answer at all           the app is not running: it says so and exits 1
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

# How long `tailscale up` may take before it is given up on, for this pass.
UP_TIMEOUT="${GALATA_TAILNET_UP_TIMEOUT:-30s}"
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
        said="$("$ts" up --timeout="$UP_TIMEOUT" 2>&1 </dev/null)"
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
