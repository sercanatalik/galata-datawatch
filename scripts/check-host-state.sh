#!/usr/bin/env bash
#
# host_state (scripts/lib/host-state.sh) says what an unattended restart
# needs of this Mac, and flags each setting that is missing with what to do
# (unattended-restart).
#
# Against a loginwindow plist and a pmset of the test's own: automatic login
# as this user is ok, as another user or off is NO with where to set it;
# restart after power loss on is ok, off is NO with the command. Screen lock
# is read through console-lock.sh --check, against a stub sysadminctl. And
# `install-services.sh --status` prints the section.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
# shellcheck source=scripts/lib/host-state.sh
source "$ROOT/scripts/lib/host-state.sh"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT

me="$(id -un)"
printf '#!/usr/bin/env bash\necho " autorestart          $(cat "%s/restart")"\n' "$T" > "$T/pmset"
printf '#!/usr/bin/env bash\necho "x sysadminctl[1:2] screenLock delay is $(cat "%s/lock")" >&2\n' "$T" > "$T/sysadminctl"
# A stub `defaults` (macOS's alone): `write <domain> autoLoginUser <who>`
# keeps <who> in <domain>.user, and `read` answers it, or fails where unset.
cat > "$T/defaults" <<'STUB'
#!/usr/bin/env bash
case "$1" in
    write) printf '%s' "$4" > "$2.user" ;;
    read) [[ -f "$2.user" ]] && cat "$2.user" ;;
    *) exit 1 ;;
esac
STUB
chmod 755 "$T/pmset" "$T/sysadminctl" "$T/defaults"

state() {  # state <login|-> <restart> <lock>: host_state's lines in $T/out
    rm -f "$T/lw.user"
    [[ "$1" != - ]] && "$T/defaults" write "$T/lw" autoLoginUser "$1"
    printf '%s' "$2" > "$T/restart"; printf '%s' "$3" > "$T/lock"
    GALATA_DEFAULTS_BIN="$T/defaults" GALATA_LOGINWINDOW_PLIST="$T/lw" GALATA_PMSET_BIN="$T/pmset" GALATA_SYSADMINCTL_BIN="$T/sysadminctl" \
        host_state > "$T/out"
}
line() { grep "^$1"$'\t' "$T/out" | cut -f2; }

problems=()

state "$me" 1 immediate
[[ "$(line 'automatic login')" == "ok: as $me" ]] || problems+=("automatic login as this user was not ok: $(line 'automatic login')")
[[ "$(line 'screen lock')" == ok:* ]] || problems+=("an immediate screen lock was not ok: $(line 'screen lock')")
[[ "$(line 'restart after power loss')" == ok:* ]] || problems+=("autorestart 1 was not ok")

state - 0 "5 seconds"
[[ "$(line 'automatic login')" == NO:*"Automatically log in as"* ]] || problems+=("automatic login off was not flagged with where to set it: $(line 'automatic login')")
[[ "$(line 'screen lock')" == NO:*"sysadminctl -screenLock immediate"* ]] || problems+=("a 5-second screen lock was not flagged with the fix: $(line 'screen lock')")
[[ "$(line 'restart after power loss')" == "NO: off"*"autorestart 1" ]] || problems+=("autorestart 0 was not flagged with the fix: $(line 'restart after power loss')")

state someone-else 1 immediate
[[ "$(line 'automatic login')" == NO:*"someone-else"* ]] || problems+=("automatic login as another user was not flagged: $(line 'automatic login')")

grep -q 'printf .%-34s %s\\n. HOST' scripts/install-services.sh && grep -q '< <(host_state)' scripts/install-services.sh \
    || problems+=("install-services.sh --status does not print the HOST section")

if (( ${#problems[@]} )); then
    printf 'check-host-state.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-host-state.sh: ok — automatic login, screen lock and restart after power loss are each ok or flagged with what to do, and --status prints them"
