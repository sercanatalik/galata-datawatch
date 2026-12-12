#!/usr/bin/env bash
#
# The one program every service agent runs: set the environment one service
# needs, and `exec` it.
#
#   run-service.sh nats
#   run-service.sh capture <venue>
#   run-service.sh ledger <venue>
#   run-service.sh flows
#   run-service.sh markets
#   run-service.sh algo <name>                   one algo (add-algo-runner)
#   run-service.sh --check <service> [<venue>]   every precondition, then `ready`;
#                                                starts nothing
#
# **Every service runs in a container of its own** (Apple's `container`), at
# the CPUs and memory its line in var/containers.conf states. A service with no
# line does not start, and the refusal names the service and the missing
# limit: there is no native start to fall back to. The one native service,
# galata-tower, was retired on 2026-11-28 (`retire-galata-tower`).
#
# **Each service gets only its own secrets**, read from the deployment's vault
# through a token minted for that service alone
# (var/tokens/<service>.gvt, 0600; scripts/mint-service-tokens.sh): NATS all
# the broker passwords, capture its own venue's, the ledger its own venue's
# account addresses and the fingerprint key, and
# the scheduling lane none — it is built to hold no credential.
# Secrets never go in a launchd plist, which is mode 0644 and readable by
# every user on the machine.
#
# **`exec`, so a stop reaches the service.** launchd stops a job with SIGTERM;
# a wrapper that stayed resident would take the signal itself and leave the
# binary to be SIGKILLed twenty seconds later, unflushed.
#
# launchd's environment is nearly empty, so PATH is set here and every path
# is absolute from this file's location.

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/vault-tools.sh
source "$ROOT/scripts/lib/vault-tools.sh"
# shellcheck source=scripts/lib/container-tools.sh
source "$ROOT/scripts/lib/container-tools.sh"
export PATH="/opt/homebrew/bin:/usr/local/bin:$HOME/.local/bin:/usr/bin:/bin"
export NO_COLOR=1
cd "$ROOT"

refuse() { echo "run-service: REFUSED — $1" >&2; record_start refused "$1"; exit 2; }

# **Each start is recorded** in the status folder, service-<service>.json: a
# start just before the hand-over, a refusal with its reason here, the ten most
# recent kept (scripts/lib/start_record.py). launchd retries a refused or
# exited service every ten seconds and says so only in its log; the
# deployment's health reads this (add-service-health-monitoring, design D5).
# Never under --check, which starts nothing. Best effort: a record that cannot
# be written must not change what the launcher does. GALATA_STATUS_DIR moves
# it, for a test.
RECORD_AS=""
status_dir() {
    if [[ -n "${GALATA_STATUS_DIR:-}" ]]; then printf '%s' "$GALATA_STATUS_DIR"; return; fi
    local line
    if [[ -n "${GALATA_CONFIG:-}" ]] \
        && line="$(python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" paths.status 2>/dev/null)"; then
        printf '%s' "${line%%$'\t'*}"
    else
        printf '%s' "$ROOT/var/status"
    fi
}
record_start() {  # record_start started | record_start refused <reason>
    (( ${CHECK:-0} )) && return 0
    [[ -n "$RECORD_AS" ]] || return 0
    python3 "$ROOT/scripts/lib/start_record.py" "$(status_dir)" "$RECORD_AS" "$@" >/dev/null 2>&1 || true
}

# **--check: would this service start?** Every precondition below, plus that
# its token opens and has not expired, and then `ready` in place of the exec.
# A restart is when a missing binary or a lapsed token is found otherwise:
# galata-tower's (since retired) installed copy was missing for a day while
# --status read `pid 1770 yes` (say-a-service-cannot-restart).
CHECK=0
if [[ "${1:-}" == --check ]]; then CHECK=1; shift; fi

# The one exec every branch ends in: the program is tested first, so a missing
# one is refused by name rather than by bash, and under --check it is reported
# instead of run.
start() {
    [[ -x "$1" ]] || refuse "no program at $1"
    if (( CHECK )); then
        local note
        note="$(config_verdict "$1")"
        echo "ready: $*${note:+ ($note)}"
        exit 0
    fi
    record_start started
    exec "$@"
}

# **Would this binary accept the configuration it will be handed?** The
# document is parsed strictly, so a key the deployed build predates makes the
# restart fail, and nothing said so before 2026-09-26's near-miss
# (a-restart-checks-the-config). Asked only of programs that read the
# document, and only under --check. A build older than --check-config is
# already running on this config, so "cannot tell" is said, not refused.
config_verdict() {  # prints a note, or refuses
    local program="$1" answer
    [[ -n "${GALATA_CONFIG:-}" ]] || return 0
    case "${program##*/}" in
        galata-datawatch|galata-ledger) ;;
        *) return 0 ;;
    esac
    answer="$("$program" --check-config "$GALATA_CONFIG" 2>/dev/null </dev/null | head -1)"
    case "$answer" in
        ok:*) ;;
        refused:*) refuse "${program##*/} refuses $GALATA_CONFIG: ${answer#refused: }" ;;
        *) echo "config not checked: this build predates --check-config" ;;
    esac
}

# Start a command with named secrets from the vault, read through THIS
# SERVICE'S token — the vault refuses any name the token was not minted for.
#
#   from_vault <service> --only NAME [--only NAME ...] -- <command> [args ...]
#
# `gv run`, from galata-vault 0.5.0 on: given a token file it uses that token
# or refuses, and it refuses a name outside the token's allow-list rather than
# starting the command without it. Before 0.5.0 it ignored the file and read
# through the owner key, which this machine holds — so the version is checked
# first (scripts/lib/vault-tools.sh), and an older gv is never handed a token.
# `gv run` execs, so the service replaces it and nothing resident holds the
# values.
#
# The token's expiry is judged before the start, by galata-token-expiry: a
# lapsed one is refused here, by name, and one inside the warning window logs
# a line and starts anyway — a valid token is never refused.
from_vault() {
    local service="$1" token="$ROOT/var/tokens/$1.gvt"; shift
    [[ -f "$token" ]] || refuse "no token at $token — scripts/mint-service-tokens.sh"
    local mode
    # GNU's form first. BSD stat (macOS) refuses `-c` and falls through to its
    # own; GNU stat takes `-f` as "file system status" and SUCCEEDS, printing a
    # paragraph — so the other order never reached GNU's form on Linux, and the
    # launch guard failed there on every token (CI, 2026-11-25).
    mode="$(stat -c %a "$token" 2>/dev/null || stat -f %Lp "$token")"
    [[ "$mode" == 600 || "$mode" == 400 ]] \
        || refuse "$token is mode $mode; a token must be 0600 or 0400"
    local judge="$ROOT/target/release/galata-token-expiry"
    [[ -x "$judge" ]] \
        || refuse "no galata-token-expiry — cargo build --release -p galata-datawatch-vault"
    local gv
    gv="$(gv_tool 2>&1)" || refuse "$gv"

    local names="" name
    while [[ $# -gt 0 && "$1" != -- ]]; do
        [[ "$1" == --only && -n "${2:-}" ]] || refuse "from_vault: expected --only NAME, got '$1'"
        name="$2"; shift 2
        # gv run skips, with a warning, a name that cannot be a variable; here
        # that would be a service started without its secret.
        is_env_name "$name" || refuse "'$name' cannot be an environment variable, so $service would start without it"
        names="${names:+$names,}$name"
    done
    [[ "${1:-}" == -- && -n "$names" && $# -ge 2 ]] \
        || refuse "from_vault: usage: <service> --only NAME ... -- <command>"
    shift

    export GV_SERVER="${GV_SERVER:-http://127.0.0.1:8750}"
    export GV_TOKEN_FILE="$token"
    # "<unix> <YYYY-MM-DD> <days> <ok|WARN|EXPIRED>"
    # Two facts that must not read alike. A vault that did not answer is an
    # outage: start it and the next attempt works, with this same token. A
    # token the vault refuses will never work again, and the remedy is a
    # re-mint. launchd retries either way; the operator reads which.
    local expiry
    if ! expiry="$("$judge" 2>&1 </dev/null)"; then
        case "$expiry" in
            *"could not reach"*)
                refuse "the vault did not answer at $GV_SERVER, so $service's secrets cannot be read — start the vault; $service's token is not the problem (${expiry#galata-token-expiry: })" ;;
            *)
                refuse "$token does not open: ${expiry#galata-token-expiry: }" ;;
        esac
    fi
    local date days state
    read -r _ date days state <<< "$expiry"
    case "$state" in
        ok) ;;
        WARN)
            (( CHECK )) || echo "run-service: WARNING $service's token expires on $date ($days days); after that the service cannot restart. Re-mint with scripts/mint-service-tokens.sh, then scripts/install-services.sh" >&2 ;;
        EXPIRED) refuse "$token has expired ($date) — scripts/mint-service-tokens.sh" ;;
        *) refuse "$token: galata-token-expiry said '$expiry', which is no verdict" ;;
    esac
    # Under --check, the program after `--` is what gv run would exec.
    (( CHECK )) && start "$@"
    [[ -x "$1" ]] || refuse "no program at $1"
    record_start started
    exec "$gv" run --only "$names" -- "$@"
}

# **The document is composed at every start** (compose-deployment-config):
# the committed config/datawatch.toml followed by this machine's
# var/datawatch.overlay.toml ([broker], [ledger]), written to
# var/datawatch.local.toml. So a committed change reaches a service at its
# next start, and nothing is copied by hand; on 2026-11-28 four committed
# instruments did not reach capture until they were. Without the overlay's
# [broker], capture archives and publishes nothing. A table in both, a hand
# edit to the composed document, or a hand-kept one refuses the start, by
# name (scripts/lib/compose_config.py). Under --check it is composed in
# memory and nothing is written. No overlay and no local document: the
# committed file, as before. Every service that reads the document reads the
# same one.
use_config() {
    local said
    if (( CHECK )); then
        # What a start would compose, in a file of the check's own outside
        # var/, removed when the check exits.
        CHECK_CONFIG="$(mktemp "${TMPDIR:-/tmp}/galata-config.XXXXXX")" || refuse "could not make a file for the check's composition"
        trap 'rm -f "$CHECK_CONFIG"' EXIT
        said="$(python3 "$ROOT/scripts/lib/compose_config.py" "$ROOT" --check "$CHECK_CONFIG" 2>&1)" \
            || refuse "${said#compose-config: REFUSED — }"
    else
        said="$(python3 "$ROOT/scripts/lib/compose_config.py" "$ROOT" 2>&1)" \
            || refuse "${said#compose-config: REFUSED — }"
    fi
    export GALATA_CONFIG="$said"
}

# **A service in a container of its own** (Apple `container`). Its line in
# var/containers.conf states its CPU and memory, because a container given
# neither gets 4 CPUs and 1 GiB whatever the service is; a service with no
# line is refused here, by name.
#
#   in_container <spec> <image> [container-run option ...]
#
# checks every precondition and sets CONTAINER_RUN to the words that start
# the container: `<tool> run --rm --name <name> --cpus N --memory M <options>
# <image>`. The caller appends the program and hands the line to `start` or
# to `from_vault`, so it is `exec`ed like any other service: `container run`
# stays in the foreground, launchd's SIGTERM reaches it, and it passes the
# stop to the container's process.
DATAWATCH_IMAGE="$(service_image capture)"
NATS_IMAGE="$(service_image nats)"
FLOWS_IMAGE="$(service_image flows)"
MARKETS_IMAGE="$(service_image markets)"
# Where galata-markets is published on the tailnet address.
MARKETS_PORT="${GALATA_MARKETS_PORT:-8780}"
CONTAINER_RUN=()
# deployment_line <n>: line n of this machine's role and leaf settings
# (scripts/lib/deployment.py: role, leaf listen, leaf remote, tape source);
# a malformed var/deployment.toml refuses every service.
deployment_line() {
    local said
    said="$(python3 "$ROOT/scripts/lib/deployment.py" "$ROOT" 2>&1)" || refuse "${said#deployment: }"
    sed -n "${1}p" <<<"$said"
}

# A development deployment takes its market data from production
# (feed-dev-from-production-markets): it subscribes to no venue, and its tape
# is production's, copied. So it starts no capture and no flows.
refuse_on_development() {
    [[ "$(deployment_line 1)" == development ]] \
        && refuse "$1 does not run on a development deployment: it takes its market data from production's broker and its tape from production's (var/deployment.toml)"
    return 0
}

in_container() {
    local spec="$1" image="$2"; shift 2
    local tool said limits cpus memory name
    tool="$(container_tool 2>&1)" || refuse "$tool"
    said="$(container_running "$tool" 2>&1)" || refuse "$said"
    said="$(container_image "$tool" "$image" 2>&1)" || refuse "$said"
    limits="$(container_limits "$spec" 2>&1)" || refuse "$limits"
    # Every stated limit together must fit the machine (add-algo-runner,
    # design D12): `container` would accept them all and swap.
    said="$(limits_fit 2>&1)" || refuse "$said"
    read -r cpus memory <<< "$limits"
    name="$(container_name "$spec")"
    # A container left by a crash, or by a client that lost its connection,
    # still holds the name. Not under --check, which starts and stops nothing.
    if (( ! CHECK )); then "$tool" rm -f "$name" >/dev/null 2>&1 || true; fi
    CONTAINER_RUN=("$tool" run --rm --name "$name" --cpus "$cpus" --memory "$memory" "$@" "$image")
}

# The `-v` words for a service's own roots, each read from the configuration
# (scripts/lib/config_roots.py) and seen to exist. A root that is missing is
# refused, never created here: an empty archive made by a typo in a path
# looks exactly like a capture that has just started.
#
#   root_mounts <key> [<key> ...]     sets ROOT_MOUNTS
ROOT_MOUNTS=()
root_mounts() {
    local lines host inside
    ROOT_MOUNTS=()
    lines="$(python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" "$@" 2>&1)" \
        || refuse "$GALATA_CONFIG does not say where ${*} is${lines:+: $lines}"
    while IFS=$'\t' read -r host inside; do
        [[ -n "$host" ]] || continue
        [[ -d "$host" ]] || refuse "no folder at $host, which $GALATA_CONFIG names as a root — a container is given a folder that exists; mkdir -p it if the path is right"
        ROOT_MOUNTS+=(-v "$host:$inside")
    done <<< "$lines"
}

# The same roots, **read-only**: for a service that serves them and must not
# be able to change them (galata-markets).
#
#   root_mounts_readonly <key> [<key> ...]     sets ROOT_MOUNTS
root_mounts_readonly() {
    local i host inside out=()
    root_mounts "$@"
    for (( i = 1; i < ${#ROOT_MOUNTS[@]}; i += 2 )); do
        host="${ROOT_MOUNTS[i]%%:*}"; inside="${ROOT_MOUNTS[i]#*:}"
        out+=(--mount "type=bind,source=$host,target=$inside,readonly")
    done
    ROOT_MOUNTS=("${out[@]}")
}

# The configuration a container reads: a copy, in a folder of this service's
# own, mounted read-only.
#
# A copy, because Apple's `container` mounts a FOLDER read-only and a file
# only read-write (measured 2026-11-24, 1.7.1), and the folder the
# deployment's configuration lives in is var/, which holds every service's
# token. Taken at each start, as a native service reads the file at each
# start; whole, never merged.
#
#   config_mount <name> [--reference-contact]
#                           sets CONFIG_MOUNT, and GALATA_CONFIG's path inside
#
# With --reference-contact (the jobs lane alone), the operator's bls.gov
# contact, `reference.local.toml` beside the configuration, is copied beside
# it, where update-the-reference reads it (containerise-the-signals-lane D4);
# a copy left from an earlier start is removed when the operator's is gone.
CONFIG_MOUNT=()
CONFIG_INSIDE=/app/config/datawatch.toml
config_mount() {
    local dir="$ROOT/var/run/$1" contact
    contact="$(dirname "$GALATA_CONFIG")/reference.local.toml"
    if (( ! CHECK )); then
        mkdir -p "$dir" || refuse "could not make $dir"
        chmod 700 "$dir"
        cp "$GALATA_CONFIG" "$dir/datawatch.toml" || refuse "could not copy $GALATA_CONFIG into $dir"
        rm -f "$dir/reference.local.toml"
        if [[ "${2:-}" == --reference-contact && -f "$contact" ]]; then
            cp "$contact" "$dir/reference.local.toml" || refuse "could not copy $contact into $dir"
            chmod 600 "$dir/reference.local.toml"
        fi
    fi
    CONFIG_MOUNT=(--mount "type=bind,source=$dir,target=/app/config,readonly"
                  -e "GALATA_CONFIG=$CONFIG_INSIDE" -e NO_COLOR=1)
}

# A service's state that nothing else reads: a volume of its own, at /data.
#
# The archive and the tape are folders on the host because other services and
# native tools read them. The jobs lane's run store and the broker's streams
# are read by nothing but their own service, so each gets an Apple volume,
# which one container attaches at a time. Made at the first real start and
# handed once to the image's user, who cannot write to a new volume (measured
# 2026-11-24: mode 755, owned by root). Deletable: the run store always was
# (py/flows/__init__.py, the first invariant), and the broker's streams are a
# cache of what the archive and the ledger hold.
#
# **Capture's staging volume is NOT deletable** (`stage-capture-segments-in-
# its-volume`): it holds each flush until it is promoted into the archive, so
# while its status shows payloads staged it holds the only copy. Stop capture
# cleanly first, which promotes everything; deleting it otherwise loses up to
# a promotion interval, which the next start reports as `crash_unflushed`.
# Sized when made, so it is not Apple's sparse default of 512 GiB.
#
#   own_volume <volume> <image> [size]
FLOWS_STATE="${GALATA_FLOWS_STATE:-galata-flows-state}"
NATS_STORE="${GALATA_NATS_STORE:-galata-nats-store}"
own_volume() {
    local volume="$1" image="$2" size="${3:-}" tool
    local sized=()
    [[ -n "$size" ]] && sized=(-s "$size")
    tool="$(container_tool 2>&1)" || refuse "$tool"
    container_volume "$tool" "$volume" && return 0
    "$tool" volume create "${sized[@]+"${sized[@]}"}" "$volume" >/dev/null \
        || refuse "could not create the volume $volume"
    "$tool" run --rm --name "$volume-init" --cpus 1 --memory 256M -u 0 \
            -v "$volume:/data" "$image" chown galata /data >/dev/null \
        || refuse "could not hand the volume $volume to the image's user — container volume rm $volume, then start again"
}

service="${1:-}"
# The name a start is recorded under: the service as var/containers.conf
# names it, `capture:<venue>` and `ledger:<venue>` with their venue.
case "$service" in
    capture|ledger|algo|exec|exec-guard|backup) RECORD_AS="$service${2:+:$2}" ;;
    ?*) RECORD_AS="$service" ;;
esac
case "$service" in
    nats)
        # **Every identity the generated authorization file names**, read
        # from it: the server refuses to start on a password variable it is
        # not given. A fixed list here once fell behind the file — Derive's
        # identity, added to the grants on 2026-11-24 — and the broker would
        # not have restarted.
        only=()
        secrets=()
        while read -r id; do
            [[ -n "$id" ]] || continue
            only+=(--only "$(password_var "$id")")
            secrets+=("$(password_var "$id")")
        done < <(awk '$1 == "user:" { print $2 }' "$ROOT/config/nats-authorization.conf")
        (( ${#secrets[@]} )) || refuse "config/nats-authorization.conf names no identity, so the broker would admit nobody"
        # Reached by the host's tailnet name, so published on the host's
        # tailnet address and on no other. A tailnet that is down is a reason
        # not to start: the only other addresses are loopback, which no
        # container reaches, and the LAN.
        tailnet="$(tailnet_address 2>&1)" || refuse "$tailnet"
        # config/ read-only: the server's configuration and the generated
        # authorization file it includes, which names each password as a
        # variable and holds none. The streams' store: a volume of the
        # broker's own, and nothing of var/.
        # **The deployment's role and leaf** (feed-dev-from-production-markets,
        # design D4), from var/deployment.toml, absent = production with no
        # leaf, which starts exactly as before this change. A production
        # broker may listen for development's leaf; a development broker dials
        # production's as dev-feed and receives its market data, one way.
        deployment="$(python3 "$ROOT/scripts/lib/deployment.py" "$ROOT" 2>&1)" || refuse "${deployment#deployment: }"
        role="$(sed -n 1p <<<"$deployment")"
        leaf_listen="$(sed -n 2p <<<"$deployment")"
        leaf_remote="$(sed -n 3p <<<"$deployment")"
        nats_config="$ROOT/config"
        leaf_publish=()
        start=(galata-bus -- nats-server -c /etc/galata/nats-server.conf -a 0.0.0.0 -p 4222)
        if [[ "$leaf_listen" == yes || -n "$leaf_remote" ]]; then
            # A configuration folder of the run's own: the committed server
            # configuration and authorization, the JetStream domain of the
            # role inside its block, and the leaf block beside them. Written
            # whole at every start; config/ itself is never edited.
            nats_config="$ROOT/var/run/nats-config"
            python3 "$ROOT/scripts/lib/nats_config.py" "$ROOT" "$role" "$leaf_listen" "$nats_config" \
                || refuse "could not build the broker's configuration for the $role role"
            if [[ "$leaf_listen" == yes ]]; then
                # Published on the tailnet address alone, as every reached
                # port is (host-service-addressing).
                leaf_publish=(--publish "$tailnet:7422:7422")
            else
                # The remote's URL carries dev-feed's password, which exists
                # only in the container's environment: built there, and only
                # from letters and digits, so nothing in it needs escaping.
                start=(/bin/sh -c 'case "$GALATA_BROKER_PASSWORD_DEV_FEED" in ""|*[!A-Za-z0-9]*) echo "run-service: dev-feed'"'"'s password must be letters and digits alone, to go into the leaf URL unescaped" >&2; exit 2;; esac; export GALATA_DEV_FEED_URL="nats-leaf://dev-feed:${GALATA_BROKER_PASSWORD_DEV_FEED}@'"$leaf_remote"':7422"; exec galata-bus -- nats-server -c /etc/galata/nats-server.conf -a 0.0.0.0 -p 4222')
            fi
        fi
        in_container nats "$NATS_IMAGE" -i \
            --mount "type=bind,source=$nats_config,target=/etc/galata,readonly" \
            -v "$NATS_STORE:/data" \
            --publish "$tailnet:4222:4222" "${leaf_publish[@]+"${leaf_publish[@]}"}"
        if (( ! CHECK )); then own_volume "$NATS_STORE" "$NATS_IMAGE"; fi
        # galata-bus applies the stream table once the server answers, and
        # becomes the server meanwhile (exec), so launchd's stop reaches it
        # directly. -a 0.0.0.0, inside the container: the published port
        # arrives on the container's own address, not its loopback.
        from_vault nats "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- \
            "${start[@]}"
        ;;
    capture)
        venue="${2:-}"
        [[ -n "$venue" ]] || refuse "usage: run-service.sh capture <venue> [--import <dir>]"
        refuse_on_development "capture:$venue"
        use_config
        # An import reads a folder of rescued pages, which no container is
        # given: it is a one-off, run by hand, beside a stopped service.
        [[ $# -le 2 ]] || refuse "capture:$venue runs in a container, and '${*:3}' needs a folder it is not given — stop the service and run that by hand: target/release/galata-datawatch $venue ${*:3}"
        secret="$(password_var "datawatch-$venue")"
        root_mounts paths.archive paths.status
        config_mount "$(container_name "capture:$venue")"
        # **Its staging volume**, where the configuration stages
        # (`stage-capture-segments-in-its-volume`): each flush durable in a
        # volume of this container's own, the archive receiving one merged
        # segment per partition each promotion. A volume and never a host
        # folder: a host folder is the cost this exists to avoid.
        staging_mount=()
        staging_volume=""
        if staging="$(python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" capture.staging 2>/dev/null)"; then
            staging_host="${staging%%$'\t'*}"
            staging_inside="${staging#*$'\t'}"
            [[ "$staging_host" == "$staging_inside" && "$staging_inside" == /* ]] \
                || refuse "capture.staging must be an absolute path inside the container, where its own volume is attached — not a folder on the host"
            staging_volume="galata-capture-$venue-staging"
            staging_mount=(-v "$staging_volume:$staging_inside")
        fi
        # -i: the secret arrives on standard input (lib/hand-secrets.sh), never
        # with -e, which Apple's container writes to its own state.
        in_container "capture:$venue" "$DATAWATCH_IMAGE" -i "${ROOT_MOUNTS[@]}" "${CONFIG_MOUNT[@]}" \
            "${staging_mount[@]+"${staging_mount[@]}"}"
        if [[ -n "$staging_volume" ]]; then
            if (( CHECK )); then
                container_volume "$(container_tool)" "$staging_volume" \
                    || echo "would make $staging_volume, capture's staging volume, 1G"
            else
                own_volume "$staging_volume" "$DATAWATCH_IMAGE" 1G
            fi
        fi
        from_vault "capture-$venue" --only "$secret" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "$secret" -- \
            "${CONTAINER_RUN[@]}" with-secrets "$secret" -- galata-datawatch "$venue"
        ;;
    ledger)
        venue="${2:-}"
        [[ -n "$venue" ]] || refuse "usage: run-service.sh ledger <venue>"
        use_config
        names="$(python3 "$ROOT/scripts/lib/ledger_vars.py" "$GALATA_CONFIG" "$venue")" \
            || refuse "$GALATA_CONFIG declares no ledger account on $venue"
        only=()
        secrets=()
        while IFS= read -r name; do only+=(--only "$name"); secrets+=("$name"); done <<< "$names"
        # Its record, its projection when one is declared, and the status
        # folder; never the archive or the tape, which are not its own.
        root_mounts ledger.root paths.status
        mounts=("${ROOT_MOUNTS[@]}")
        if python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" ledger.tape >/dev/null 2>&1; then
            root_mounts ledger.tape
            mounts+=("${ROOT_MOUNTS[@]}")
        fi
        config_mount "$(container_name "ledger:$venue")"
        in_container "ledger:$venue" "$DATAWATCH_IMAGE" -i "${mounts[@]}" "${CONFIG_MOUNT[@]}"
        from_vault "ledger-$venue" "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- galata-ledger "$venue"
        ;;
    vault)
        # Once a service here: `gv-server local`, on loopback, with its data
        # in ~/.local/share/galata-vault. The deployment's vault is now the
        # hosted one, which galata-vault runs in a container of its own and
        # publishes on this machine's loopback at the same port, so GV_SERVER
        # above still finds it. Said by name, because an old agent's plist
        # still asks for this.
        refuse "the vault is no longer a service of this deployment: start the hosted vault (galata-vault: deploy/apple-container/gv-container up), and remove the old agent with scripts/install-services.sh --uninstall vault"
        ;;
    flows)
        refuse_on_development flows
        # The archive and the tape, which its tools maintain; the status
        # folder, where the record's judge writes its report
        # (add-service-health-monitoring, design D7); its own state; the
        # configuration. No secret, by design and by check-python-flows.sh; no
        # ledger. Its interface can start any registered flow, so its port is
        # published on this Mac's loopback alone and behind cereyan's token
        # (below); `container exec galata-flows cereyan runs ls` still works.
        #
        # Eight flows (containerise-the-signals-lane): the signals lane, too,
        # with two more folders, read-write. galata-research's reference
        # store, which update-the-reference refreshes and jump_risk fits on,
        # at the path py/flows/reference.py computes from /app; refused when
        # absent, since an empty store would be refetched from 2020 by hand.
        # And the signals' state beside the tape (jump_risk's monthly fits),
        # made when absent: a first deployment has none. The operator's bls.gov
        # contact arrives beside the configuration, in its copied folder. Its
        # run store is /data/cereyan-3 on this volume; /data/cereyan beside it
        # is the 2.x store, kept for a rollback (upgrade-datawatch-cereyan-3-4).
        use_config
        root_mounts paths.archive paths.tape paths.status
        lane_mounts=("${ROOT_MOUNTS[@]}")
        # GALATA_REFERENCE names another store on the host (the launch guard's
        # scratch one); unset, it is the sibling checkout's, as natively.
        reference="${GALATA_REFERENCE:-$(cd "$ROOT/.." && pwd)/galata-research/var/reference}"
        [[ -d "$reference" ]] || refuse "no reference store at $reference, which derive-the-signals and update-the-reference need — seed it once with galata-fetch in galata-research"
        lane_mounts+=(-v "$reference:/galata-research/var/reference")
        tape_line="$(python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" paths.tape)" \
            || refuse "$GALATA_CONFIG does not say where paths.tape is"
        state_host="$(dirname "${tape_line%%$'\t'*}")/signals-state"
        state_inside="$(dirname "${tape_line#*$'\t'}")/signals-state"
        if [[ ! -d "$state_host" ]]; then
            (( CHECK )) && echo "would make $state_host, the signals' state" \
                        || { mkdir -p "$state_host" || refuse "could not make $state_host"; }
        fi
        (( CHECK )) && [[ ! -d "$state_host" ]] || lane_mounts+=(-v "$state_host:$state_inside")
        config_mount "$(container_name flows)" --reference-contact
        # The interface on this Mac's loopback only, never the tailnet. The
        # image's command binds the container's own loopback, which the
        # published port does not reach, so the command is restated bound to
        # all of the container's addresses: beyond loopback cereyan requires
        # the token it writes to <home>/token on the state volume, so it can
        # still start any flow only for whoever holds that.
        in_container flows "$FLOWS_IMAGE" "${lane_mounts[@]}" "${CONFIG_MOUNT[@]}" -v "$FLOWS_STATE:/data" \
            --publish 127.0.0.1:4200:4200
        if (( ! CHECK )); then own_volume "$FLOWS_STATE" "$FLOWS_IMAGE"; fi
        start "${CONTAINER_RUN[@]}" cereyan serve . --no-open --host 0.0.0.0 --port 4200
        ;;
    markets)
        # galata-markets (add-galata-markets): the archive and the tape
        # read-only, which it serves and must not be able to change; the
        # configuration; its bus password and its clients' tokens on standard
        # input; and its port published on the tailnet address alone, as the
        # broker's is, for clients on the tailnet.
        use_config
        # The status folder too, read-only: the deployment's health is judged
        # from the reports in it (add-service-health-monitoring, design D2).
        root_mounts_readonly paths.archive paths.tape paths.status
        mounts=("${ROOT_MOUNTS[@]}")
        # The ledger's projection, read-only, where one is declared: account
        # history up to its bound, by alias (add-markets-accounts, design D7).
        # **Never the ledger's record**, [ledger] root, whose answers hold
        # addresses.
        if python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" ledger.tape >/dev/null 2>&1; then
            root_mounts_readonly ledger.tape
            mounts+=("${ROOT_MOUNTS[@]}")
        fi
        # galata-paper's projection, read-only, where it exists: paper
        # accounts' history up to its bound (add-paper-trading). Never its
        # record, var/paper, which holds every paper command.
        if [[ -d "$ROOT/var/paper-tape" ]]; then
            mounts+=(--mount "type=bind,source=$ROOT/var/paper-tape,target=/app/var/paper-tape,readonly")
        fi
        # Its state folder, var/state, **writable**: every change to the algo
        # records, the strategy overrides and the watchlist is kept there
        # before it is made (add-state-backup). Owner-only, and never created
        # here: a deployment that has not made it is told to.
        [[ -d "$ROOT/var/state" ]] \
            || refuse "no folder at $ROOT/var/state — mkdir -m 700 it: galata-markets keeps every change to its buckets there"
        mounts+=(-v "$ROOT/var/state:/app/var/state")
        config_mount "$(container_name markets)"
        secrets=(); only=()
        while read -r name; do secrets+=("$name"); only+=(--only "$name"); done < <(markets_secrets)
        # The tokens it forwards the desk's watcher and voice requests with,
        # where this machine's configuration declares where those answer
        # (`[markets.forward]`, scripts/lib/forward_vars.py). None declared:
        # none handed, as on every machine before it.
        forwarded="$(python3 "$ROOT/scripts/lib/forward_vars.py" "$GALATA_CONFIG" 2>&1)" \
            || refuse "[markets.forward] could not be read from $GALATA_CONFIG"
        while read -r name; do
            [[ -n "$name" ]] || continue
            secrets+=("$name"); only+=(--only "$name")
        done <<< "$forwarded"
        tailnet="$(tailnet_address 2>&1)" || refuse "$tailnet"
        # Two malloc arenas, not glibc's eight per CPU: an answer built on a
        # blocking thread left its arena at that answer's peak, and with
        # fourteen arenas of 64 MiB resident the container crept from 1.0 to
        # 1.4 GiB between answers and was killed at 2G (2026-12-07).
        # The listener admitted by tailnet login (tailnet-admission), where
        # this machine's configuration declares one: published on this Mac's
        # LOOPBACK and nowhere else, for Tailscale Serve to front. Serve
        # proxies only to its own machine, so it is the one port of a reached
        # service that is not on the tailnet address. The port is the one
        # `[markets.admitted] listen` names, read from the document the
        # service itself reads. No such table: no such port.
        admitted_publish=()
        admitted_port="$(python3 "$ROOT/scripts/lib/admitted_port.py" "$GALATA_CONFIG" 2>&1)" \
            || refuse "$admitted_port"
        if [[ -n "$admitted_port" ]]; then
            [[ "$admitted_port" != 8780 ]] \
                || refuse "[markets.admitted] listen names port 8780, which is galata-markets' token port inside the container"
            admitted_publish=(--publish "127.0.0.1:$admitted_port:$admitted_port")
        fi
        in_container markets "$MARKETS_IMAGE" -i "${mounts[@]}" "${CONFIG_MOUNT[@]}" \
            -e MALLOC_ARENA_MAX=2 --publish "$tailnet:$MARKETS_PORT:8780" \
            "${admitted_publish[@]+"${admitted_publish[@]}"}"
        from_vault markets "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- galata-markets
        ;;
    risk)
        # galata-risk (add-risk-controls): the configuration (its [broker]
        # url, the [risk] limits from the overlay), its broker password and
        # its galata-markets token on standard input, and galata-markets'
        # tailnet address. It publishes no port: it reads galata-markets and
        # publishes to the bus, and nothing reaches it. From the markets
        # image, which builds it.
        use_config
        config_mount "$(container_name risk)"
        secrets=("$(password_var risk)" GALATA_MARKETS_TOKEN_RISK)
        only=(--only "${secrets[0]}" --only "${secrets[1]}")
        tailnet="$(tailnet_address 2>&1)" || refuse "$tailnet"
        in_container risk "$MARKETS_IMAGE" -i "${CONFIG_MOUNT[@]}"
        from_vault risk "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- galata-risk \
            --markets "http://$tailnet:$MARKETS_PORT"
        ;;
    paper)
        # galata-paper (add-paper-trading): its record and its projection,
        # var/paper and var/paper-tape, each owner-only and written by it
        # alone; the status folder, for its report; the configuration; and its
        # broker password on standard input.
        # It publishes no port and reaches no venue: it reads the market window
        # and the paper order stream, and publishes paper accounts. From the
        # markets image, which builds it.
        #
        # **Fixed roots, not [paper] keys**, while the deployment's capture
        # and ledger images predate the loader that accepts a [paper] table: a
        # table they do not know would stop them at their next start. The
        # paths are galata-paper's defaults, under /app as the repository is.
        use_config
        mounts=()
        for root in paper paper-tape; do
            [[ -d "$ROOT/var/$root" ]] || refuse "no folder at $ROOT/var/$root — mkdir -m 700 it: galata-paper's record and projection are folders that exist"
            mounts+=(-v "$ROOT/var/$root:/app/var/$root")
        done
        # And the status folder, where it writes its report, paper.json, for
        # the deployment's health, as a ledger writes its own.
        root_mounts paths.status
        mounts+=("${ROOT_MOUNTS[@]}")
        config_mount "$(container_name paper)"
        secret="$(password_var paper)"
        in_container paper "$MARKETS_IMAGE" -i "${mounts[@]}" "${CONFIG_MOUNT[@]}"
        from_vault paper --only "$secret" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "$secret" -- \
            "${CONTAINER_RUN[@]}" with-secrets "$secret" -- galata-paper
        ;;
    algo)
        # One algo (add-algo-runner, design D5), from an image built in a
        # private repository and named on this machine alone. The
        # configuration read-only, for the bus's address; the status folder,
        # for its report; nothing of the record. Its two secrets on standard
        # input: the one `algos` bus password every algo shares, which may
        # only read, and its own galata-markets token. galata-markets is
        # reached on the tailnet as every client reaches it; its own start is
        # not touched by any algo's.
        name="${2:-}"
        [[ "$name" =~ ^[A-Za-z0-9_-]{1,40}$ ]] \
            || refuse "usage: run-service.sh algo <name>, a name of letters, digits, '-' and '_', at most 40"
        image="$(service_image "algo:$name")"
        [[ -n "$image" ]] \
            || refuse "no image is named for algos: set GALATA_ALGOS_IMAGE, or write the image's name in var/algos.image — an algo's image is built in its own repository"
        use_config
        root_mounts paths.status
        config_mount "$(container_name "algo:$name")"
        token_var="GALATA_MARKETS_TOKEN_ALGO_$(printf '%s' "${name//-/_}" | tr '[:lower:]' '[:upper:]')"
        secrets=("$(password_var algos)" "$token_var")
        only=(--only "${secrets[0]}" --only "${secrets[1]}")
        tailnet="$(tailnet_address 2>&1)" || refuse "$tailnet"
        in_container "algo:$name" "$image" -i "${ROOT_MOUNTS[@]}" "${CONFIG_MOUNT[@]}"
        from_vault "algo-$name" "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- \
            galata-algos --algo "$name" --markets "http://$tailnet:$MARKETS_PORT"
        ;;
    exec|exec-guard)
        # galata-exec, the one process holding a venue trading key, and its
        # guard, which cancels its account's orders when its heartbeat stops
        # (add-hyperliquid-algo-execution). Each in a container of its own,
        # from the markets image. The status folder, for its report (and,
        # for the guard, galata-exec's heartbeat); the ledger's record
        # **read-only**, for the bindings its sub-accounts are resolved by;
        # nothing else. Its secrets, named by [exec.<venue>]
        # (scripts/lib/exec_vars.py), on standard input, through its own
        # token: no other container is given its key.
        venue="${2:-}"
        [[ "$venue" =~ ^[a-z0-9-]+$ ]] || refuse "usage: run-service.sh $service <venue>"
        use_config
        role=exec; [[ "$service" == exec-guard ]] && role=guard
        names="$(python3 "$ROOT/scripts/lib/exec_vars.py" "$GALATA_CONFIG" "$venue" "$role")" \
            || refuse "$GALATA_CONFIG declares no [exec.$venue] for galata-$service to trade"
        only=()
        secrets=()
        while IFS= read -r name; do only+=(--only "$name"); secrets+=("$name"); done <<< "$names"
        root_mounts paths.status
        mounts=("${ROOT_MOUNTS[@]}")
        root_mounts_readonly ledger.root
        mounts+=("${ROOT_MOUNTS[@]}")
        config_mount "$(container_name "$service:$venue")"
        in_container "$service:$venue" "$MARKETS_IMAGE" -i "${mounts[@]}" "${CONFIG_MOUNT[@]}"
        from_vault "$service-$venue" "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- "galata-$service" "$venue"
        ;;
    backup)
        # One backup job (add-state-backup, design D4 and D5): restic and
        # galata-backup-run, from the backup-job image, against the backup
        # host's append-only rest-server that var/backup.toml names. Each
        # job is given what it backs up **read-only**, path by path, and the
        # status folder for its report; nothing else of var/. Its two secrets
        # (the repositories' password, its own rest-server login) on standard
        # input, through its own token.
        repo="${2:-}"
        conf="$ROOT/var/backup.toml"
        [[ -f "$conf" ]] || refuse "no $conf: write one naming the backup host's rest-server (deploy/nas/README.md)"
        jobs="$(python3 "$ROOT/scripts/lib/backup_conf.py" "$conf" --jobs 2>&1)" || refuse "$jobs"
        known="$(printf '%s' "$jobs" | tr '\n' '|')"
        printf '%s\n' "$jobs" | grep -qx -- "$repo" || refuse "usage: run-service.sh backup <$known>"
        rest="$(python3 "$ROOT/scripts/lib/backup_conf.py" "$conf" rest 2>&1)" || refuse "$rest"
        use_config
        root_mounts paths.status
        mounts=("${ROOT_MOUNTS[@]}")
        if [[ "$repo" == restore-test ]]; then
            # The weekly restore test (task 6.1): both repositories restored
            # into the container's own scratch, never into var/; the
            # deployment's configuration, for the tape rebuild; the status
            # folder for its report. The password and both logins.
            config_mount backup-restore-test
            secrets=(GALATA_BACKUP_RESTIC_PASSWORD GALATA_BACKUP_REST_RECORDS GALATA_BACKUP_REST_MARKET)
            only=(--only "${secrets[0]}" --only "${secrets[1]}" --only "${secrets[2]}")
            in_container "backup:$repo" "$(service_image "backup:$repo")" -i "${mounts[@]}" "${CONFIG_MOUNT[@]}" \
                -e "RESTIC_CACHE_DIR=/tmp/restic-cache"
            from_vault "backup-$repo" "${only[@]}" -- \
                /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
                "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- \
                galata-restore-test --records "rest:$rest/galata-records" --market "rest:$rest/galata-market" \
                    --status /app/var/status --scratch /tmp/restore-test
        fi
        case "$repo" in
            records)
                repository=galata-records; login=records
                # Apple's `container` mounts a folder, never a file
                # (config_mount): the machine's configuration files are
                # copied into a folder of this job's own, mounted read-only
                # at /app/var, and the record's folders and the status folder
                # are mounted inside it, each onto a mount point made there
                # (a read-only folder cannot have one made in it). The
                # snapshot's paths stay var/<name>.
                staged="$ROOT/var/run/galata-backup-records"
                inner=()
                if (( ! CHECK )); then
                    rm -rf "$staged" && mkdir -p "$staged/status" && chmod 700 "$staged" \
                        || refuse "could not make $staged"
                fi
                for p in ledger paper state; do
                    [[ -d "$ROOT/var/$p" ]] || continue
                    (( CHECK )) || mkdir "$staged/$p" || refuse "could not make $staged/$p"
                    inner+=(--mount "type=bind,source=$ROOT/var/$p,target=/app/var/$p,readonly")
                done
                for f in datawatch.overlay.toml containers.conf reference.local.toml algos.image backup.toml; do
                    if [[ -f "$ROOT/var/$f" ]] && (( ! CHECK )); then
                        cp -p "$ROOT/var/$f" "$staged/$f" || refuse "could not copy var/$f into $staged"
                    fi
                done
                mounts=(--mount "type=bind,source=$staged,target=/app/var,readonly" "${mounts[@]}" "${inner[@]+"${inner[@]}"}") ;;
            market)
                repository=galata-market; login=market
                [[ -d "$ROOT/var/archive" ]] || refuse "no folder at $ROOT/var/archive"
                mounts+=(--mount "type=bind,source=$ROOT/var/archive,target=/app/var/archive,readonly") ;;
            reference)
                repository=galata-market; login=market
                where="$(python3 "$ROOT/scripts/lib/backup_conf.py" "$conf" reference)"
                [[ -d "$where" ]] || refuse "no folder at $where, which var/backup.toml names as the reference store"
                mounts+=(--mount "type=bind,source=$where,target=/app/reference,readonly") ;;
        esac
        login_var="GALATA_BACKUP_REST_$(printf '%s' "$login" | tr '[:lower:]' '[:upper:]')"
        secrets=(GALATA_BACKUP_RESTIC_PASSWORD "$login_var")
        only=(--only "${secrets[0]}" --only "${secrets[1]}")
        in_container "backup:$repo" "$(service_image "backup:$repo")" -i "${mounts[@]}" \
            -e "RESTIC_REPOSITORY=rest:$rest/$repository" -e "RESTIC_REST_USERNAME=$login" \
            -e "RESTIC_CACHE_DIR=/tmp/restic-cache"
        from_vault "backup-$repo" "${only[@]}" -- \
            /bin/bash "$ROOT/scripts/lib/hand-secrets.sh" "${secrets[@]}" -- \
            "${CONTAINER_RUN[@]}" with-secrets "${secrets[@]}" -- \
            galata-backup-run "$repo" --root /app --status /app/var/status
        ;;
    tape-copy)
        # **Development's tape is production's** (feed-dev-from-production-
        # markets, design D5): copied hourly over ssh into the configured
        # tape, after production's projection (:40) and signals (:45). Files
        # change only once the whole transfer has arrived (--delay-updates,
        # --delete-after), so a copy that fails leaves the tape as it was. Its
        # outcome goes to the status folder. Native: no container, no secret.
        [[ "$(deployment_line 1)" == development ]] \
            || refuse "tape-copy runs on a development deployment alone: production writes its own tape (var/deployment.toml)"
        source="$(deployment_line 4)"
        [[ -n "$source" ]] || refuse "no [tape] source in var/deployment.toml: production's tape as <host>:<path>"
        use_config
        tape_line="$(python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" paths.tape)" \
            || refuse "$GALATA_CONFIG does not say where paths.tape is"
        tape="${tape_line%%$'\t'*}"
        status_line="$(python3 "$ROOT/scripts/lib/config_roots.py" "$GALATA_CONFIG" "$ROOT" paths.status)" \
            || refuse "$GALATA_CONFIG does not say where paths.status is"
        status="${status_line%%$'\t'*}/tape-copy.json"
        if (( CHECK )); then
            echo "ready: tape-copy from $source into $tape, reported in $status"
            exit 0
        fi
        mkdir -p "$tape"
        began="$(python3 -c 'import time; print(int(time.time() * 1e6))')"
        if said="$(rsync -a --delete-after --delay-updates --rsh="ssh -o BatchMode=yes -o ConnectTimeout=20" \
                "${source%/}/" "$tape/" 2>&1)"; then
            outcome=ok
        else
            outcome="$(tail -1 <<<"$said")"
        fi
        python3 - "$status" "$began" "$outcome" "$source" <<'PY'
import json, os, sys, time
path, began, outcome, source = sys.argv[1], int(sys.argv[2]), sys.argv[3], sys.argv[4]
try:
    report = json.load(open(path))
except (OSError, ValueError):
    report = {}
report.update(service="tape-copy", source=source, written_micros=int(time.time() * 1e6))
if outcome == "ok":
    report.update(last_success_micros=began, last_failure=None)
else:
    report.update(last_failure=outcome[:300], last_failure_micros=began)
tmp = path + ".tmp"
os.makedirs(os.path.dirname(path), exist_ok=True)
json.dump(report, open(tmp, "w"), indent=2)
os.replace(tmp, path)
PY
        [[ "$outcome" == ok ]] || refuse "the tape copy from $source failed, and the tape is as it was: $outcome"
        exit 0
        ;;
    *)
        refuse "usage: run-service.sh [--check] nats | capture <venue> | ledger <venue> | flows | markets | risk | paper | algo <name> | exec <venue> | exec-guard <venue> | backup <records|market|reference|restore-test> | tape-copy"
        ;;
esac
