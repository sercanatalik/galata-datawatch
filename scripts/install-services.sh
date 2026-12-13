#!/usr/bin/env bash
#
# Install — or remove — galata's long-running services as launchd agents.
#
#   install-services.sh [--uninstall] [service ...]
#   install-services.sh --status
#
#   services: nats  capture:<venue>  ledger:<venue>  flows  markets  risk  paper
#             algo:<name>  exec:<venue>  exec-guard:<venue>  vault-hosted
#             tailnet  container-system  console-lock  boot-report
#             (default: all four below, with capture:hyperliquid; a ledger is
#             installed only when named, since it needs accounts in the vault
#             first)
#
# **Host jobs, not containers**: a script run on this Mac itself, with no
# image, no limits and no secret (host_script below).
#   tailnet            every ten minutes, starts Tailscale if it is stopped
#                      (scripts/tailnet-up.sh); every other service answers
#                      on the tailnet address
#   container-system   at login and every five minutes, starts Apple's
#                      container system if it is stopped
#                      (scripts/container-system-up.sh)
#   console-lock       once per session, locks the console after the
#                      automatic login (scripts/console-lock.sh). Loading it
#                      runs it: installing it locks the screen
#   boot-report        once per session, says whether every long-running job
#                      came back, through the watcher (scripts/boot-report.sh)
# The last three are what make a reboot with nobody present come back by
# itself (unattended-restart), with the HOST settings --status reports.
#
# **The vault: `vault-hosted`.** The deployment's vault is the hosted one
# (galata-vault: deploy/apple-container), run here in the foreground by
# `gv-container run` and kept alive like any service. It starts sealed, which
# services do not mind: they read gv-server with their own tokens. Installing
# it removes a container under its name that launchd did not start — one left
# by `gv-container up` — and uninstalling it stops the vault. `vault` is the
# old `gv-server local` agent: `--uninstall vault` still removes it, and
# nothing installs it.
#
# **Not the tower.** galata-tower, the operator UI, was the one native
# service; it was retired on 2026-11-28 (`retire-galata-tower`), and every
# service now runs in a container of its own.
#
# Legacy's shape (scripts/install-compact-job.sh), for long-running jobs:
# render the tracked template into ~/Library/LaunchAgents (untracked — it is
# nothing but this machine's paths), lint it, then bootout + bootstrap so an
# install REPLACES rather than stacks, and ask launchctl whether it loaded.
#
# **One process per service.** A hand-started instance of the same service —
# `nohup galata-datawatch hyperliquid`, say — is stopped first: two captures
# of one venue are two writers of one archive scope.
#
# macOS only. Elsewhere this is a systemd unit per service with the same
# ExecStart; run-service.sh does not care which manager runs it.

set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/vault-tools.sh
source "$ROOT/scripts/lib/vault-tools.sh"
# shellcheck source=scripts/lib/container-tools.sh
source "$ROOT/scripts/lib/container-tools.sh"
# shellcheck source=scripts/lib/host-state.sh
source "$ROOT/scripts/lib/host-state.sh"
# The installed galata-vault tool (gv): vetted before a restart like anything
# else freshly installed.
VAULT_BIN="$(vault_bin_dir)"
TEMPLATE="$ROOT/deploy/launchd/com.galata.service.plist.in"
# The periodic jobs' (add-state-backup): run on a schedule, never kept alive.
JOB_TEMPLATE="$ROOT/deploy/launchd/com.galata.job.plist.in"
# The watches': a script run at a fixed interval, on this Mac itself.
WATCH_TEMPLATE="$ROOT/deploy/launchd/com.galata.watch.plist.in"
# How often the tailnet watch looks, in seconds: ten minutes.
TAILNET_EVERY=600
# How often the container-system watch looks: five minutes (unattended-restart).
CONTAINER_SYSTEM_EVERY=300
# The jobs run once per session, at login (unattended-restart).
ONCE_TEMPLATE="$ROOT/deploy/launchd/com.galata.once.plist.in"

# **Host jobs**: a script run on this Mac itself, with no container, no image
# and no secret. Each is its own script, which answers --check.
#   host_script <service>   the script's name under scripts/, or nothing
host_script() {
    case "$1" in
        tailnet) echo tailnet-up.sh ;;
        container-system) echo container-system-up.sh ;;
        console-lock) echo console-lock.sh ;;
        boot-report) echo boot-report.sh ;;
    esac
}
AGENTS="$HOME/Library/LaunchAgents"
DOMAIN="gui/$(id -u)"

refuse() { echo "install-services: REFUSED — $1" >&2; exit 1; }
[[ "$(uname)" == Darwin ]] || refuse "launchd is macOS; elsewhere write a systemd unit running scripts/run-service.sh"

# **A twin: the service's binary, running, and not launchd's.** Found by the
# executable's basename, plus the argument that picks the instance, and never
# by a regex over the whole command line. Those regexes drifted: they missed a
# debug-built galata-tower (since retired) that ran for a day beside the
# launchd one, its var/bin copy, and `galata-datawatch-vault <venue>`, which is a second writer
# of one archive scope (know-a-twin-by-its-binary). Matching the executable
# also cannot match the shell doing the matching. What launchd owns is the
# job's pid and its descendants: run-service.sh and `gv run` exec, so
# the job's pid is the service itself.
#
#   twins_of <spec>    one "pid<TAB>command" line per twin
# **One rule, for every service**: `kind:instance` is `com.galata.kind.instance`
# and a service with no instance is `com.galata.<name>`. It was a list of
# kinds, and `exec` and `exec-guard` were never added to it: their label came
# out as `com.galata.exec:<venue>`, which launchd has no job under, so
# `--status` found nothing of launchd's and called both running containers
# twins (found 2026-12-05). The install below takes its label from here too,
# so the two cannot disagree again.
label_of() {
    echo "com.galata.${1/:/.}"
}

owned_by_launchd() {  # the job's pid and every descendant, one per line
    local job
    job="$(launchctl print "$DOMAIN/$(label_of "$1")" 2>/dev/null | awk '$1 == "pid" && $2 == "=" {print $3; exit}')"
    [[ -n "$job" ]] || return 0
    ps -axo pid=,ppid= | awk -v root="$job" '
        { parent[$1] = $2 }
        END {
            owned[root] = 1; print root
            do { grew = 0
                 for (p in parent) if (!(p in owned) && (parent[p] in owned)) { owned[p] = 1; print p; grew = 1 }
            } while (grew)
        }'
}

wait_unloaded() {  # wait_unloaded <label>: until launchd no longer has it, or refuse
    # `bootout` can return while the job's process is still exiting, and a
    # `bootstrap` over a label still registered fails `5: Input/output error`
    # with the service left unloaded. Found reinstalling the lane twice on
    # 2026-09-27 (a-reinstall-waits-for-launchd). 30 s is launchd's default
    # exit timeout, 20 s, which no template overrides, plus margin.
    local i
    for i in $(seq 1 60); do
        launchctl print "$DOMAIN/$1" >/dev/null 2>&1 || return 0
        sleep 0.5
    done
    refuse "$1 was still loaded 30 s after bootout"
}

twins_of() {
    local spec="$1" bins="" want=""
    case "$spec" in
        nats) bins="nats-server galata-bus"; want="$ROOT/config/nats-server.conf config/nats-server.conf $ROOT/config/nats-authorization.conf config/nats-authorization.conf" ;;
        capture:*) bins="galata-datawatch galata-datawatch-vault"; want="${spec#capture:}" ;;
        ledger:*) bins="galata-ledger galata-ledger-vault"; want="${spec#ledger:}" ;;
        flows) ;;
        markets) bins="galata-markets" ;;
        risk) bins="galata-risk" ;;
        paper) bins="galata-paper" ;;
        algo:*) bins="galata-algos"; want="${spec#algo:}" ;;
        exec:*) bins="galata-exec"; want="${spec#exec:}" ;;
        exec-guard:*) bins="galata-exec-guard"; want="${spec#exec-guard:}" ;;
    esac
    local owned
    owned=" $(owned_by_launchd "$spec" | tr '\n' ' ') "
    # argv[0]'s basename, not `comm`: the kernel keeps 16 characters of the
    # name (MAXCOMLEN), and `galata-datawatch-vault` is 22. `ww` so that no
    # command line is cut to the terminal's width.
    ps -axwwo pid=,args= | while read -r pid args; do
        [[ "$owned" == *" $pid "* || "$pid" == "$$" ]] && continue
        if [[ "$spec" == flows ]]; then
            # uv and python: no basename names the lane, so its arguments do,
            # and only a lane of THIS checkout (its path, or its working
            # directory) counts.
            [[ "$args" == *"cereyan serve"* ]] || continue
            if [[ "$args" != *"$ROOT"* ]]; then
                local cwd
                cwd="$(lsof -a -p "$pid" -d cwd -Fn 2>/dev/null | sed -n 's/^n//p')"
                [[ "$cwd" == "$ROOT"* ]] || continue
            fi
        else
            local argv0="${args%% *}"
            [[ " $bins " == *" ${argv0##*/} "* ]] || continue
            if [[ -n "$want" ]]; then
                # The instance argument, as a whole word: `hyperliquid`, not
                # a venue that merely contains it. `want` may list spellings.
                local found=0 word alt
                for word in ${args#"$argv0"}; do
                    for alt in $want; do [[ "$word" == "$alt" ]] && found=1; done
                done
                (( found )) || continue
            fi
        fi
        printf '%s\t%s\n' "$pid" "$args"
    done

    # The other shape a twin takes: the service's container, running, and not
    # launchd's. The same service in a container and natively is two writers
    # of one scope, exactly as two native ones are. launchd's own is the one
    # whose `container run` is the job's process; any other holder of the
    # name — a hand-started one, or one left detached — is a twin. It has no
    # pid of its own on this side, so the first column says `container`.
    local tool name state client launchds=0
    tool="$(container_tool 2>/dev/null)" || return 0
    name="$(container_name "$spec")"
    state="$(container_state "$tool" "$name" | cut -f1)"
    [[ "$state" == running ]] || return 0
    for client in $(pgrep -f "container run .*--name $name( |\$)" 2>/dev/null); do
        [[ "$owned" == *" $client "* ]] && launchds=1
    done
    (( launchds )) || printf 'container\t%s (a container under this service'"'"'s name, not started by launchd)\n' "$name"
}

# **Vet before the restart.** A freshly built binary's first launch waits
# while macOS assesses it (syspolicyd; the process sits in _dyld_start). On
# 2026-09-26 that kept galata-tower (since retired) down about four minutes,
# because launchd had already stopped the old one. So each program the start
# will exec that this workspace built is launched once, first, with an
# argument measured to exit before the program does any work, while the old
# instance still serves (vet-before-the-restart).
#
#   galata-token-expiry --help      usage line, exit 2
#   gv --help                       help text
#   galata-datawatch|ledger --help  refused as a venue, before connecting
vet() {  # vet <label> <program>...
    local label="$1" program arg s took; shift
    for program in "$@"; do
        [[ -x "$program" ]] || continue
        case "$program" in
            "$ROOT"/*|"$VAULT_BIN"/*) ;;
            *) continue ;;   # uv, Homebrew's nats-server: vetted long ago
        esac
        arg=--help
        s=$SECONDS
        "$program" "$arg" >/dev/null 2>&1 </dev/null || true
        took=$((SECONDS - s))
        (( took >= 5 )) && echo "vetted ${program##*/} in ${took}s while $label kept running"
    done
    return 0
}

vet_programs() {  # the programs a service's start would exec
    local spec="$1" said=""
    case "$spec" in
        nats|flows|markets|risk|paper) said="$("$ROOT/scripts/run-service.sh" --check "$spec" 2>/dev/null)" ;;
        capture:*) said="$("$ROOT/scripts/run-service.sh" --check capture "${spec#capture:}" 2>/dev/null)" ;;
        ledger:*) said="$("$ROOT/scripts/run-service.sh" --check ledger "${spec#ledger:}" 2>/dev/null)" ;;
        algo:*) said="$("$ROOT/scripts/run-service.sh" --check algo "${spec#algo:}" 2>/dev/null)" ;;
        exec:*) said="$("$ROOT/scripts/run-service.sh" --check exec "${spec#exec:}" 2>/dev/null)" ;;
        exec-guard:*) said="$("$ROOT/scripts/run-service.sh" --check exec-guard "${spec#exec-guard:}" 2>/dev/null)" ;;
        backup:*) said="$("$ROOT/scripts/run-service.sh" --check backup "${spec#backup:}" 2>/dev/null)" ;;
    esac
    if [[ "$said" == ready:* ]]; then set -- $said; echo "$2"; fi
    case "$spec" in
        # The two a secret-holding start runs before the service itself.
        nats|markets|risk|paper|capture:*|ledger:*|algo:*|exec:*|exec-guard:*|backup:*)
            echo "$ROOT/target/release/galata-token-expiry"
            echo "$VAULT_BIN/gv" ;;
    esac
    return 0
}

# --status: every loaded com.galata.* agent, and whether this installer
# manages it. Added when legacy's com.galata.compact.testnet was found still
# loaded, exiting 127 on every run, reading as one of these in launchctl list
# because nothing listed what the deployment had loaded.
if [[ "${1:-}" == --status ]]; then
    printf '%-34s %-10s %s\n' LABEL "PID/EXIT" MANAGED
    launchctl list | awk '$3 ~ /^com\.galata\./ {print $1, $2, $3}' | sort -k3 | while read -r pid status label; do
        case "$label" in
            com.galata.nats|com.galata.flows|com.galata.markets|com.galata.risk|com.galata.paper|com.galata.capture.*|com.galata.ledger.*|com.galata.algo.*|com.galata.exec.*|com.galata.exec-guard.*|com.galata.backup.*|com.galata.vault-hosted|com.galata.container-system|com.galata.console-lock|com.galata.boot-report|com.galata.tailnet) managed=yes ;;
            com.galata.vault) managed="NO — the vault is no longer a service here; --uninstall vault removes it" ;;
            *) managed="NO — not rendered by this installer" ;;
        esac
        if [[ "$pid" == "-" ]]; then state="exit $status"; else state="pid $pid"; fi
        printf '%-34s %-10s %s\n' "$label" "$state" "$managed"
    done

    # Restart: would each loaded service start again? run-service.sh --check
    # runs the start's own preconditions and starts nothing. A running service
    # hides a missing binary or a lapsed token until its next restart;
    # galata-tower (since retired) ran a day with its installed copy missing.
    echo
    printf '%-34s %s\n' RESTART "WOULD IT START AGAIN"
    launchctl list | awk '$3 ~ /^com\.galata\./ {print $3}' | sort | while read -r label; do
        case "$label" in
            com.galata.capture.*) args=(capture "${label#com.galata.capture.}") ;;
            com.galata.ledger.*) args=(ledger "${label#com.galata.ledger.}") ;;
            com.galata.algo.*) args=(algo "${label#com.galata.algo.}") ;;
            com.galata.exec.*) args=(exec "${label#com.galata.exec.}") ;;
            com.galata.exec-guard.*) args=(exec-guard "${label#com.galata.exec-guard.}") ;;
            com.galata.backup.*) args=(backup "${label#com.galata.backup.}") ;;
            com.galata.nats|com.galata.flows|com.galata.markets|com.galata.risk|com.galata.paper|com.galata.vault-hosted) args=("${label#com.galata.}") ;;
            # The host jobs: each its own check, since run-service.sh does not
            # run them.
            com.galata.tailnet|com.galata.container-system|com.galata.console-lock|com.galata.boot-report)
                script="$(host_script "${label#com.galata.}")"
                if said="$("$ROOT/scripts/$script" --check 2>&1)"; then
                    printf '%-34s %s\n' "$label" "ready"
                else
                    printf '%-34s %s\n' "$label" "NO — ${said#*: REFUSED — }"
                fi
                continue ;;
            *) continue ;;
        esac
        if said="$("$ROOT/scripts/run-service.sh" --check "${args[@]}" 2>&1)"; then
            note=""
            [[ "$said" == *"(config not checked"* ]] && note=" (${said##*\(}"
            printf '%-34s %s\n' "$label" "ready$note"
        else
            printf '%-34s %s\n' "$label" "NO — ${said#run-service: REFUSED — }"
        fi
    done

    # The host: what an unattended restart needs of this Mac itself
    # (unattended-restart). Each a setting only a person can make, and each
    # silently undone by nothing more than a click in System Settings.
    echo
    printf '%-34s %s\n' HOST "AFTER A REBOOT WITH NOBODY HERE"
    while IFS=$'\t' read -r name verdict; do
        printf '%-34s %s\n' "$name" "$verdict"
    done < <(host_state)

    # Twins: a managed service's binary running outside launchd. A debug
    # build ran beside the launchd one for a day with nothing saying so.
    echo
    printf '%-34s %s\n' TWIN "PID  COMMAND"
    twin_count=0
    managed_specs=(nats flows markets risk paper)
    [[ -f "$AGENTS/com.galata.vault-hosted.plist" ]] && managed_specs+=(vault-hosted)
    for plist in "$AGENTS"/com.galata.capture.*.plist "$AGENTS"/com.galata.ledger.*.plist "$AGENTS"/com.galata.algo.*.plist "$AGENTS"/com.galata.exec.*.plist "$AGENTS"/com.galata.exec-guard.*.plist; do
        [[ -f "$plist" ]] || continue
        l="$(basename "$plist" .plist)"
        case "$l" in
            com.galata.capture.*) managed_specs+=("capture:${l#com.galata.capture.}") ;;
            com.galata.ledger.*) managed_specs+=("ledger:${l#com.galata.ledger.}") ;;
            com.galata.algo.*) managed_specs+=("algo:${l#com.galata.algo.}") ;;
            com.galata.exec.*) managed_specs+=("exec:${l#com.galata.exec.}") ;;
            com.galata.exec-guard.*) managed_specs+=("exec-guard:${l#com.galata.exec-guard.}") ;;
        esac
    done
    for spec in "${managed_specs[@]}"; do
        while IFS=$'\t' read -r pid cmd; do
            [[ -n "$pid" ]] || continue
            printf '%-34s %s  %s\n' "$spec" "$pid" "${cmd:0:100}"
            twin_count=$((twin_count + 1))
        done < <(twins_of "$spec")
    done
    (( twin_count )) || echo "(none — every managed service runs only under launchd)"

    # Containers: every service runs in one of its own. Each
    # installed service, and each line of var/containers.conf: whether its
    # container is running, the image it runs, the tree that image was built
    # from, and the limits it is given — or that none is stated, which is a
    # service that cannot start. A container started before the last build
    # runs the old image under the same name, and nothing else says so (the
    # BUILD section's reason, here).
    echo
    printf '%-26s %-12s %-26s %-18s %s\n' CONTAINER STATE IMAGE TREE LIMITS
    conf="$(containers_conf)"
    specs=""
    # Every service line; `reserve` is the memory of containers outside this
    # repository, which starts nothing here.
    [[ -f "$conf" ]] && specs="$(awk '!/^[[:space:]]*(#|$)/ && $1 != "reserve" {print $1}' "$conf")"
    for spec in "${managed_specs[@]}"; do
        # The vault's container and its limits are galata-vault's to state.
        [[ "$spec" == vault-hosted ]] && continue
        [[ -f "$AGENTS/$(label_of "$spec").plist" ]] || continue
        grep -qxF -- "$spec" <<< "$specs" || specs="${specs:+$specs$'\n'}$spec"
    done
    if ! ctool="$(container_tool 2>&1)"; then
        echo "($ctool)"
    elif [[ -z "$specs" ]]; then
        echo "(no service is installed, and $conf states none)"
    else
        while read -r spec; do
            name="$(container_name "$spec")"
            image="$(service_image "$spec")"
            if limits="$(container_limits "$spec" 2>&1)"; then
                read -r cpus memory <<< "$limits"
                limits="$cpus CPUs, $memory"
            else
                limits="$(sed -E 's/.*states //; s/^no .*, so no/no/; s/, so it does not start.*//; s/ — .*//' <<< "$limits")"
                limits="NO — $limits"
            fi
            tree="$(image_source_tree "$ctool" "$image" 2>/dev/null)" || tree="unlabelled"
            IFS=$'\t' read -r state _ digest <<< "$(container_state "$ctool" "$name")"
            if [[ -z "$state" ]]; then
                state="not running"
            # One says `sha256:…` and the other the bare digest (measured
            # 2026-11-24), so both are compared bare.
            elif now="$(image_digest "$ctool" "$image")" && [[ -n "$digest" && -n "$now" && "${digest#sha256:}" != "${now#sha256:}" ]]; then
                tree="STALE — started before the last build of $image; restart it"
            fi
            printf '%-26s %-12s %-26s %-18s %s\n' "$name" "$state" "$image" "${tree:-unlabelled}" "$limits"
        done <<< "$specs"
    fi
    # What they may hold together, against the machine (add-algo-runner,
    # design D12): a start that would exceed its memory is refused.
    read -r stated_cpus stated_bytes <<< "$(stated_totals)"
    host_bytes="$(host_memory_bytes 2>/dev/null || echo 0)"
    printf '%-26s %s CPUs, %s MiB stated; this machine has %s cores and %s MiB\n' TOTAL \
        "$stated_cpus" "$(( stated_bytes / 1024 / 1024 ))" \
        "$(/usr/sbin/sysctl -n hw.ncpu 2>/dev/null || nproc 2>/dev/null || echo '?')" "$(( host_bytes / 1024 / 1024 ))"

    # Capture's staging volumes (stage-capture-segments-in-its-volume). Each
    # holds payloads nowhere else holds until they are promoted into the
    # archive, so what it holds is shown beside it, from that capture's own
    # status file: a volume holding payloads is not one to delete.
    echo
    printf '%-38s %-8s %s\n' VOLUME SIZE STAGED
    volumes=""
    if ctool="$(container_tool 2>/dev/null)"; then
        volumes="$("$ctool" volume list --format json 2>/dev/null | python3 -c '
import json, sys
for v in json.load(sys.stdin):
    c = v.get("configuration", v)
    name, size = c.get("name", ""), c.get("sizeInBytes", 0)
    if name.startswith("galata-capture-") and name.endswith("-staging"):
        print(f"{name}\t{size}")
' 2>/dev/null)"
    fi
    if [[ -z "$volumes" ]]; then
        echo "(none — no capture stages)"
    else
        status_dir="$(python3 "$ROOT/scripts/lib/config_roots.py" "$ROOT/config/datawatch.toml" "$ROOT" paths.status 2>/dev/null | cut -f1)"
        while IFS=$'\t' read -r vol size; do
            venue="${vol#galata-capture-}"
            venue="${venue%-staging}"
            staged="$(python3 -c '
import json, sys
try:
    s = json.load(open(sys.argv[1])).get("staging")
except Exception:
    print("no status file"); sys.exit()
if not s:
    print("not staging, by its status")
else:
    rows, size, failing = s.get("staged_payloads"), s.get("staged_bytes"), s.get("promote_error")
    err = ", PROMOTION FAILING: " + failing if failing else ""
    print(str(rows) + " payloads, " + str(size) + " bytes" + err)
' "$status_dir/datawatch-$venue.json" 2>/dev/null)"
            printf '%-38s %-8s %s\n' "$vol" "$(( size / 1024 / 1024 ))M" "${staged:-unknown}"
        done <<< "$volumes"
    fi

    # The service tokens: a lapsed one is a service that cannot restart, and
    # nothing else says so before the day (warn-before-the-tokens-lapse). The
    # verdict — ok, WARN inside 30 days, EXPIRED — is galata-token-expiry's, so
    # the window is stated once.
    echo
    printf '%-34s %-10s %-5s %s\n' TOKEN EXPIRES DAYS STATE
    exec_bin="$ROOT/target/release/galata-token-expiry"
    for token in "$ROOT"/var/tokens/*.gvt; do
        [[ -f "$token" ]] || { echo "(no tokens in var/tokens — scripts/mint-service-tokens.sh)"; break; }
        name="$(basename "$token" .gvt)"
        if [[ ! -x "$exec_bin" ]]; then
            printf '%-34s %s\n' "$name" "unreadable: no galata-token-expiry — cargo build --release -p galata-datawatch-vault"
        elif line="$(GV_SERVER="${GV_SERVER:-http://127.0.0.1:8750}" GV_TOKEN_FILE="$token" "$exec_bin" 2>&1 </dev/null)"; then
            read -r _ date days state <<<"$line"
            printf '%-34s %-10s %-5s %s\n' "$name" "$date" "$days" "$state"
        else
            printf '%-34s %s\n' "$name" "unreadable: ${line#galata-token-expiry: }"
        fi
    done

    # Builds: a deployed binary built before a commit to its sources runs the
    # old code. A fix deployed by rebuilding galata-compact alone left
    # galata-watch judging by the old rule, and the only symptom was a false
    # finding (say-which-binaries-are-stale). Sources are what is compiled —
    # a docs, test or script commit makes nothing stale — and a binary is
    # named with the first source commit after its build.
    echo
    printf '%-34s %-16s %s\n' BUILD BUILT STATE
    build_row() {  # build_row <name> <file> <repo> <remedy> <source path>...
        local name="$1" file="$2" repo="$3" remedy="$4"; shift 4
        if [[ ! -f "$file" ]]; then
            printf '%-34s %-16s %s\n' "$name" "-" "missing — $remedy"
            return
        fi
        local built first
        built="$(stat -f %m "$file")"
        first="$(git -C "$repo" log --reverse --since="@$((built + 1))" --format='%h %s' -- "$@" 2>/dev/null | head -1)"
        if [[ -n "$first" ]]; then
            printf '%-34s %-16s %s\n' "$name" "$(date -r "$built" '+%Y-%m-%d %H:%M')" "STALE — built before $first; $remedy"
        else
            printf '%-34s %-16s %s\n' "$name" "$(date -r "$built" '+%Y-%m-%d %H:%M')" "current"
        fi
    }
    ws_sources=(':(glob)crates/*/src/**' ':(glob)crates/*/Cargo.toml' Cargo.toml Cargo.lock)
    if bins="$(cargo metadata --no-deps --offline --format-version 1 --manifest-path "$ROOT/Cargo.toml" 2>/dev/null \
            | jq -r '.packages[].targets[] | select(.kind | index("bin")) | .name' | sort)"; then
        while read -r bin; do
            [[ -n "$bin" ]] || continue
            build_row "$bin" "$ROOT/target/release/$bin" "$ROOT" \
                "cargo build --release --workspace --bins" "${ws_sources[@]}"
        done <<<"$bins"
    else
        echo "(the workspace's binaries are unlisted: cargo metadata failed)"
    fi
    exit 0
fi

UNINSTALL=0
if [[ "${1:-}" == --uninstall ]]; then UNINSTALL=1; shift; fi
services=("$@")
(( ${#services[@]} )) || services=(nats capture:hyperliquid flows markets)


for spec in "${services[@]}"; do
    case "$spec" in
        nats|flows|markets|risk|paper) service="$spec"; arg="" ;;
        tailnet) service=tailnet; arg="" ;;
        # The hosted vault, supervised (unattended-restart): galata-vault's own
        # launcher in the foreground. Not `vault`, which named the old
        # `gv-server local` agent and is kept only to remove it.
        vault-hosted) service=vault-hosted; arg="" ;;
        container-system|console-lock|boot-report) service="$spec"; arg="" ;;
        vault) (( UNINSTALL )) || refuse "the vault is no longer a service of this deployment: it is the hosted vault: install-services.sh vault-hosted. --uninstall vault removes the old agent"
               service=vault; arg="" ;;
        capture:*) service=capture; arg="${spec#capture:}"
                   [[ "$arg" =~ ^[a-z0-9-]+$ ]] || refuse "venue must be a token, got '$arg'" ;;
        ledger:*) service=ledger; arg="${spec#ledger:}"
                  [[ "$arg" =~ ^[a-z0-9-]+$ ]] || refuse "venue must be a token, got '$arg'" ;;
        algo:*) service=algo; arg="${spec#algo:}"
                [[ "$arg" =~ ^[A-Za-z0-9_-]{1,40}$ ]] || refuse "an algo's name is a token of at most 40, got '$arg'" ;;
        exec:*) service=exec; arg="${spec#exec:}"
                [[ "$arg" =~ ^[a-z0-9-]+$ ]] || refuse "venue must be a token, got '$arg'" ;;
        exec-guard:*) service=exec-guard; arg="${spec#exec-guard:}"
                [[ "$arg" =~ ^[a-z0-9-]+$ ]] || refuse "venue must be a token, got '$arg'" ;;
        tape-copy) service=tape-copy; arg="" ;;
        backup:reference) (( UNINSTALL )) || refuse "backup:reference is no longer a service of this deployment: historical data is galata-history's, backed up by hand (galata-history backup). --uninstall backup:reference removes the old agent"
                  service=backup; arg=reference ;;
        backup:*) service=backup; arg="${spec#backup:}"
                  [[ "$arg" == records || "$arg" == market || "$arg" == restore-test ]] \
                      || refuse "a backup is records, market or restore-test, got '$arg'" ;;
        *) refuse "unknown service '$spec' (nats, capture:<venue>, ledger:<venue>, flows, markets, risk, paper, algo:<name>, exec:<venue>, exec-guard:<venue>, backup:<records|market|restore-test>, tape-copy, tailnet, vault-hosted, container-system, console-lock, boot-report)" ;;
    esac
    # **The deployment's role** (feed-dev-from-production-markets): a
    # development deployment takes its market data and its tape from
    # production, so it installs no capture and no flows; only it copies the
    # tape. Removing any service is allowed on either role.
    if (( ! UNINSTALL )); then
        role="$(python3 "$ROOT/scripts/lib/deployment.py" "$ROOT" 2>&1)" || refuse "${role#deployment: }"
        role="$(sed -n 1p <<<"$role")"
        if [[ "$role" == development && ( "$service" == capture || "$service" == flows ) ]]; then
            refuse "$spec is not installed on a development deployment: it takes its market data from production's broker and its tape from production's (var/deployment.toml)"
        fi
        if [[ "$role" != development && "$service" == tape-copy ]]; then
            refuse "tape-copy is installed on a development deployment alone: production writes its own tape (var/deployment.toml)"
        fi
    fi
    # The label --status looks the job up by: one rule, in one place.
    label="$(label_of "$spec")"
    plist="$AGENTS/$label.plist"

    if (( UNINSTALL )); then
        launchctl bootout "$DOMAIN/$label" 2>/dev/null && echo "unloaded $label" || echo "$label was not loaded"
        rm -f "$plist"
        # **Unloading the agent does not stop its container.** On 2026-12-03
        # a galata-exec whose agent was booted out went on running, and
        # trading, unsupervised, until its container was stopped by hand. The
        # container under the service's name goes with the agent.
        if [[ "$service" != vault && -z "$(host_script "$service")" ]] && ctool="$(container_tool 2>/dev/null)" \
            && [[ -n "$(container_state "$ctool" "$(container_name "$spec")")" ]]; then
            "$ctool" rm -f "$(container_name "$spec")" >/dev/null 2>&1 \
                && echo "stopped its container $(container_name "$spec")" \
                || refuse "unloaded $label, but its container $(container_name "$spec") would not stop: stop it by hand"
        fi
        continue
    fi

    [[ -f "$TEMPLATE" ]] || refuse "no template at $TEMPLATE"
    case "$service" in
        # In a container of its own: its image, and a line stating its
        # limits. Installing one without either would load an agent that is
        # refused at every attempt.
        nats|capture|ledger|flows|markets|risk|paper|algo|exec|exec-guard|backup)
            said="$(container_limits "$spec" 2>&1)" || refuse "$said"
            said="$(limits_fit 2>&1)" || refuse "$said"
            ctool="$(container_tool 2>&1)" || refuse "$ctool"
            image="$(service_image "$spec")"
            [[ -n "$image" ]] || refuse "no image is named for algos: set GALATA_ALGOS_IMAGE, or write it in var/algos.image"
            said="$(container_image "$ctool" "$image" 2>&1)" || refuse "$said" ;;
    esac

    # The four that hold a secret read it through their own vault token.
    # (Not `;;&` in the case above: macOS's bash is 3.2.)
    if [[ "$service" == capture || "$service" == ledger || "$service" == nats || "$service" == markets || "$service" == risk || "$service" == paper || "$service" == algo || "$service" == exec || "$service" == exec-guard || "$service" == backup ]]; then
        [[ -x "$ROOT/target/release/galata-token-expiry" ]] \
            || refuse "no galata-token-expiry — cargo build --release -p galata-datawatch-vault first"
        said="$(gv_tool 2>&1)" || refuse "$said"
    fi

    mkdir -p "$AGENTS" "$ROOT/var/logs"
    log="$ROOT/var/logs/${label#com.galata.}.log"
    if [[ -n "$(host_script "$service")" ]]; then
        script="$(host_script "$service")"
        [[ -x "$ROOT/scripts/$script" ]] || refuse "no script at scripts/$script"
        said="$("$ROOT/scripts/$script" --check 2>&1)" || refuse "${said#*: REFUSED — }"
        case "$service" in
            tailnet|container-system)
                # A watch: at load, then at its interval.
                [[ -f "$WATCH_TEMPLATE" ]] || refuse "no template at $WATCH_TEMPLATE"
                every="$TAILNET_EVERY"
                [[ "$service" == container-system ]] && every="$CONTAINER_SYSTEM_EVERY"
                sed -e "s|@LABEL@|$label|g" -e "s|@REPO@|$ROOT|g" -e "s|@SCRIPT@|$script|g" \
                    -e "s|@LOG@|$log|g" -e "s|@INTERVAL@|$every|g" "$WATCH_TEMPLATE" > "$plist" ;;
            *)
                # Once per session, at login.
                [[ -f "$ONCE_TEMPLATE" ]] || refuse "no template at $ONCE_TEMPLATE"
                sed -e "s|@LABEL@|$label|g" -e "s|@REPO@|$ROOT|g" -e "s|@SCRIPT@|$script|g" \
                    -e "s|@LOG@|$log|g" "$ONCE_TEMPLATE" > "$plist" ;;
        esac
    elif [[ "$service" == tape-copy ]]; then
        # Hourly at :55, after production's projection (:40) and its signals
        # (:45), so each copy carries the hour's tape (design D5).
        said="$("$ROOT/scripts/run-service.sh" --check tape-copy 2>&1)" || refuse "${said#run-service: REFUSED — }"
        schedule='    <dict><key>Minute</key><integer>55</integer></dict>'
        [[ -f "$JOB_TEMPLATE" ]] || refuse "no template at $JOB_TEMPLATE"
        sed -e "s|@LABEL@|$label|g" -e "s|@REPO@|$ROOT|g" -e "s|@SERVICE@|$service|g" \
            -e "s|@ARG@|$arg|g" -e "s|@LOG@|$log|g" -e "s|@SCHEDULE@|$schedule|" "$JOB_TEMPLATE" > "$plist"
    elif [[ "$service" == backup ]]; then
        # Its schedule (design D4): the records and the archive hourly, apart
        # so they never run together.
        case "$arg" in
            records) schedule='    <dict><key>Minute</key><integer>5</integer></dict>' ;;
            market) schedule='    <dict><key>Minute</key><integer>35</integer></dict>' ;;
            # The restore test weekly, Sunday 03:10, clear of every backup.
            restore-test) schedule='    <dict><key>Weekday</key><integer>0</integer><key>Hour</key><integer>3</integer><key>Minute</key><integer>10</integer></dict>' ;;
        esac
        [[ -f "$JOB_TEMPLATE" ]] || refuse "no template at $JOB_TEMPLATE"
        sed -e "s|@LABEL@|$label|g" -e "s|@REPO@|$ROOT|g" -e "s|@SERVICE@|$service|g" \
            -e "s|@ARG@|$arg|g" -e "s|@LOG@|$log|g" -e "s|@SCHEDULE@|$schedule|" "$JOB_TEMPLATE" > "$plist"
    else
        sed -e "s|@LABEL@|$label|g" -e "s|@REPO@|$ROOT|g" -e "s|@SERVICE@|$service|g" \
            -e "s|@ARG@|$arg|g" -e "s|@LOG@|$log|g" "$TEMPLATE" > "$plist"
    fi
    # An empty @ARG@ would hand the service an empty argument; drop that line.
    [[ -z "$arg" ]] && sed -i '' '/<string><\/string>/d' "$plist"
    plutil -lint "$plist" >/dev/null || refuse "rendered plist does not parse: $plist"

    programs=()
    while IFS= read -r program; do [[ -n "$program" ]] && programs+=("$program"); done < <(vet_programs "$spec")
    (( ${#programs[@]} )) && vet "$label" "${programs[@]}"

    # Replace, never stack — and never beside a hand-started twin.
    launchctl bootout "$DOMAIN/$label" 2>/dev/null || true
    wait_unloaded "$label"
    # A container under this service's name that launchd did not start goes
    # first: the agent is unloaded, so whatever holds the name now is a twin.
    if [[ -z "$(host_script "$service")" ]] && ctool="$(container_tool 2>/dev/null)" && [[ -n "$(container_state "$ctool" "$(container_name "$spec")")" ]]; then
        echo "removing a container left under $(container_name "$spec")"
        "$ctool" rm -f "$(container_name "$spec")" >/dev/null 2>&1 \
            || refuse "a container under $(container_name "$spec") would not stop"
    fi
    twin_pids() { twins_of "$spec" | cut -f1 | grep -E '^[0-9]+$' | tr '\n' ' '; }
    pids="$(twin_pids)"
    if [[ -n "${pids// }" ]]; then
        echo "stopping a hand-started $spec (pid ${pids% })"
        # SIGINT first: a capture built before SIGTERM was a clean stop still
        # stops cleanly on it. Then SIGTERM, because a process started with
        # `nohup … &` from a non-interactive shell inherits SIGINT IGNORED —
        # found when galata-tower (since retired), which installed no handler,
        # would not stop.
        kill -INT $pids 2>/dev/null
        for _ in $(seq 1 10); do [[ -z "$(twin_pids | tr -d ' ')" ]] && break; sleep 1; done
        if [[ -n "$(twin_pids | tr -d ' ')" ]]; then
            kill -TERM $(twin_pids) 2>/dev/null
            for _ in $(seq 1 20); do [[ -z "$(twin_pids | tr -d ' ')" ]] && break; sleep 1; done
        fi
        [[ -z "$(twin_pids | tr -d ' ')" ]] || refuse "a hand-started $spec would not stop"
    fi
    launchctl bootstrap "$DOMAIN" "$plist" || refuse "launchctl bootstrap failed for $plist"
    launchctl print "$DOMAIN/$label" >/dev/null 2>&1 || refuse "$label did not load"
    echo "loaded $label  (log: $log)"
done
