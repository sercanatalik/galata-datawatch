#!/usr/bin/env bash
#
# The check that is run at each deploy of galata-markets' listener admitted by
# tailnet login (tailnet-admission, "What a caller on the host itself is, is
# stated").
#
#   admitted-listener-check.sh <serve port>
#
#   <serve port>   the HTTPS port Tailscale Serve fronts the listener on
#   the loopback port is read from this machine's configuration:
#   `[markets.admitted] listen`
#
# **Why it exists.** A request that reaches that listener through Tailscale
# Serve is served as the client `desk`, which is granted real orders. Two
# things make that safe, and neither is a promise of anybody's: they are how
# Tailscale and Apple's `container` behave today.
#
#   1. Serve states the login of the device asking, and it is reached from
#      the tailnet alone. A Serve entry opened to the internet (Funnel) would
#      hand the listener requests with no login, which it refuses; the entry
#      is still wrong, and this says so.
#   2. A container on this Mac is never admitted by the listener. Round Serve
#      (the container network's gateway, its own loopback) it cannot connect
#      at all (measured 2026-11-24 and again 2026-12-11). Through Serve it
#      either cannot connect, as with Tailscale's Mac app, or it connects and
#      Serve states no login for it, so the listener refuses it, as with
#      Homebrew's `tailscaled` (measured 2026-12-13: Serve passed the request
#      on with the container's own address and no login; refused `no_login`).
#      An algo runs in a container, and is the code here least trusted with
#      the desk's rights.
#
# So after a deploy, and after any update of Tailscale or of `container`, this
# proves both again, and **exits non-zero when either no longer holds**. A
# deploy that it fails is stopped: remove the Serve entry
# (`tailscale serve --https=<serve port> off`) and the listener answers nobody.
#
# What it checks, in order:
#
#   a. Serve has an entry on <serve port> that proxies to the loopback port,
#      and that entry is not open to Funnel.
#   b. From this Mac, the entry answers /health as galata-markets. Otherwise
#      nothing below would mean anything: a listener that is down refuses
#      a container too.
#   c. From a throwaway container of the markets image, on the default
#      network, neither of these connects:
#        the network's gateway, the loopback port   (round Serve)
#        127.0.0.1, the loopback port               (the container's own)
#      and, so that "does not connect" is known to mean something, the same
#      container DOES connect to galata-markets' token port by the tailnet
#      name.
#   d. Through Serve (the host's tailnet name, <serve port>), the same
#      container either does not connect, or asks /v1/health (behind the
#      login on this listener) and is refused for who it is: "no login was
#      stated" or "this login is not admitted". Any other answer fails: an
#      answer that admits it, and one that cannot be read, since then nobody
#      knows what Serve stated for it. The request is made with the image's
#      own `openssl s_client`, which needs no other tool in the image.
#
# It reads no secret and changes nothing: the container is removed when it
# exits. Bash 3.2, as macOS ships.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/container-tools.sh
source "$ROOT/scripts/lib/container-tools.sh"

SERVE_PORT="${1:-}"
# The document the services read: the composition, where this machine has an
# overlay, else the committed file.
CONFIG="${GALATA_CONFIG:-}"
if [[ -z "$CONFIG" ]]; then
    CONFIG="$ROOT/var/datawatch.local.toml"
    [[ -f "$CONFIG" ]] || CONFIG="$ROOT/config/datawatch.toml"
fi
MARKETS_PORT="${GALATA_MARKETS_PORT:-8780}"
CURL="${GALATA_CURL_BIN:-/usr/bin/curl}"
# How long, in seconds, one connection may take before it counts as not made.
WAIT="${GALATA_ADMITTED_CHECK_WAIT:-5}"

fail() { printf 'admitted-listener-check: FAILED: %s\n' "$1" >&2; exit 1; }
unable() { printf 'admitted-listener-check: could not run: %s\n' "$1" >&2; exit 2; }

[[ "$SERVE_PORT" =~ ^[0-9]{2,5}$ ]] \
    || unable "usage: admitted-listener-check.sh <serve port>   (the HTTPS port Tailscale Serve fronts the listener on)"
ADMITTED_PORT="$(python3 "$ROOT/scripts/lib/admitted_port.py" "$CONFIG" 2>&1)" || unable "$ADMITTED_PORT"
[[ -n "$ADMITTED_PORT" ]] \
    || unable "$CONFIG declares no [markets.admitted]: there is no admitted listener to check"

ts="$(tailnet_tool 2>&1)" || unable "$ts"
tool="$(container_tool 2>&1)" || unable "$tool"
image="$(service_image markets)"
said="$(container_image "$tool" "$image" 2>&1)" || unable "$said"
address="$(tailnet_address 2>&1)" || unable "$address"

status="$("$ts" status --json 2>/dev/null </dev/null)" || unable "Tailscale gave no status"
name="$(printf '%s' "$status" | python3 -c 'import json, sys
print(json.load(sys.stdin)["Self"]["DNSName"].rstrip("."))' 2>/dev/null)"
[[ -n "$name" ]] || unable "Tailscale states no tailnet name for this machine"

# a. The Serve entry: there, to the loopback port, and tailnet-only.
serve="$("$ts" serve status --json 2>/dev/null </dev/null)" || unable "Tailscale gave no Serve status"
entry="$(printf '%s' "$serve" | python3 -c 'import json, sys
serve, name, port, loop = json.load(sys.stdin), sys.argv[1], sys.argv[2], sys.argv[3]
hostport = name + ":" + port
handlers = ((serve.get("Web") or {}).get(hostport) or {}).get("Handlers") or {}
proxy = (handlers.get("/") or {}).get("Proxy", "")
wanted = {"http://127.0.0.1:" + loop, "http://localhost:" + loop}
if not handlers:
    print("absent")
elif proxy not in wanted or len(handlers) != 1:
    print("elsewhere")
elif (serve.get("AllowFunnel") or {}).get(hostport):
    print("funnel")
else:
    print("ok")' "$name" "$SERVE_PORT" "$ADMITTED_PORT" 2>/dev/null)"
case "$entry" in
    ok) ;;
    absent) fail "Tailscale Serve has no entry on port $SERVE_PORT — add it: tailscale serve --bg --https=$SERVE_PORT http://127.0.0.1:$ADMITTED_PORT" ;;
    elsewhere) fail "the Serve entry on port $SERVE_PORT does not proxy / to the loopback port $ADMITTED_PORT and nothing else" ;;
    funnel) fail "the Serve entry on port $SERVE_PORT is open to the internet (Funnel) — it must be tailnet-only: tailscale funnel --https=$SERVE_PORT off" ;;
    *) unable "the Serve status could not be read" ;;
esac

# b. It answers, from this Mac, as galata-markets.
health="$("$CURL" -s -m "$WAIT" "https://$name:$SERVE_PORT/health" 2>/dev/null </dev/null)"
[[ "$health" == *'"service":"galata-markets"'* ]] \
    || unable "the listener does not answer /health through Serve as galata-markets — is it running with [markets.admitted] declared? Nothing can be said about who reaches a listener that is down"

# c. From a container: nothing that leads to the listener connects, and the
# token port does. One line per try: "<what> open" or "<what> closed".
probe='
try() {
    if timeout "$4" bash -c "exec 3<>/dev/tcp/$2/$3" 2>/dev/null; then echo "$1 open"; else echo "$1 closed"; fi
}
gateway=""
while read -r _ destination hex _; do
    if [ "$destination" = 00000000 ]; then
        gateway="$((16#${hex:6:2})).$((16#${hex:4:2})).$((16#${hex:2:2})).$((16#${hex:0:2}))"
        break
    fi
done < /proc/net/route
# Through Serve, a connection is asked who it is: the status line, then the
# first line of the answer that holds the refusal, on one line.
ask() {
    printf "GET /v1/health HTTP/1.1\r\nHost: %s:%s\r\nUser-Agent: galata-admitted-check\r\nConnection: close\r\n\r\n" "$1" "$2" \
        | timeout "$3" openssl s_client -quiet -connect "$1:$2" -servername "$1" 2>/dev/null \
        | tr -d "\r" \
        | awk "NR == 1 { printf \"serve-answer %s\", \$2 } /\"error\"/ { printf \" %s\", substr(\$0, 1, 200) } END { print \"\" }"
}
try token "$1" "$2" "$5"
try serve "$1" "$3" "$5"
case "$(try serve "$1" "$3" "$5")" in
    "serve open") ask "$1" "$3" "$5" ;;
esac
try loopback 127.0.0.1 "$4" "$5"
if [ -n "$gateway" ]; then try gateway "$gateway" "$4" "$5"; else echo "gateway unknown"; fi
'
seen="$("$tool" run --rm --name "galata-admitted-check-$$" --cpus 1 --memory 256M \
            --entrypoint /usr/bin/bash "$image" \
            -c "$probe" probe "$name" "$MARKETS_PORT" "$SERVE_PORT" "$ADMITTED_PORT" "$WAIT" 2>/dev/null </dev/null)"
if [[ "$seen" == *"gateway unknown"* || "$seen" != *gateway* ]]; then
    unable "the container could not name its network's gateway, so one way round Serve was not tried: $(printf '%s' "$seen" | tr '\n' ';')"
fi

say_tried() { printf '%s' "$seen" | tr '\n' ';'; }
[[ "$seen" == *"token open"* ]] \
    || unable "the container did not reach galata-markets' token port by the tailnet name either, so its failing to reach the listener proves nothing: $(say_tried)"
through=""
if [[ "$seen" == *"serve closed"* ]]; then
    through="does not connect through Serve"
else
    answer="$(printf '%s\n' "$seen" | grep '^serve-answer' | head -1)"
    case "$answer" in
        "serve-answer 403 "*"no login was stated"* | "serve-answer 403 "*"this login is not admitted"*)
            through="connects through Serve and is refused for who it is (${answer#serve-answer })" ;;
        "serve-answer 2"* | "serve-answer 3"*)
            fail "a container on this Mac was ADMITTED by the listener through Tailscale Serve (${answer#serve-answer }): it would be served as the owner. Remove the entry now: tailscale serve --https=$SERVE_PORT off" ;;
        *)
            fail "a container on this Mac reached the listener through Tailscale Serve, and its answer does not say it was refused for who it is (${answer:-no answer read}): nobody knows what Serve stated for it. Remove the entry now: tailscale serve --https=$SERVE_PORT off" ;;
    esac
fi
[[ "$seen" == *"gateway closed"* ]] \
    || fail "a container on this Mac reached the listener's loopback port by its network's gateway: it could state any login. Stop galata-markets' admitted listener"
[[ "$seen" == *"loopback closed"* ]] \
    || fail "a container on this Mac reached the listener's port on its own loopback"

printf 'admitted-listener-check: ok — Serve fronts the listener on port %s, tailnet-only; it answers as galata-markets; a container reaches the token port and neither the listener'"'"'s loopback port by the gateway nor its own loopback; and it %s\n' "$SERVE_PORT" "$through"
