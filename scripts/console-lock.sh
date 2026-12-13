#!/usr/bin/env bash
#
# Lock the console when the session starts (unattended-restart, design D2).
#
#   console-lock.sh           lock it: put the display to sleep
#   console-lock.sh --check   would that lock it? starts nothing
#
# **Why it exists.** This Mac logs in by itself at boot, so the deployment's
# launch jobs run after a reboot with nobody present. Until something locks
# it, that session is open at the console. This job runs at load (the
# session's start) and locks it.
#
# **How it locks.** macOS has no supported command that locks the screen. It
# has one that sleeps the display (`pmset displaysleepnow`), and a display
# that sleeps locks the session when screen lock is `immediate`. So the lock
# is only as good as that setting, and --check, the installer and --status
# all read it. Setting it takes the user's password, so it is never set
# here: `sysadminctl -screenLock immediate -password -`, once, by hand.
#
# It waits a few seconds first (GALATA_CONSOLE_LOCK_DELAY, default 10): at an
# automatic login the session is still coming up when launch jobs start, and
# a display put to sleep before the session exists has nothing to lock.
#
# Installed by scripts/install-services.sh as `console-lock`, from the
# once-per-session template. NOTE: loading it runs it, so installing it
# locks the screen.
set -euo pipefail

export PATH="/usr/sbin:/usr/bin:/bin"
SYSADMINCTL="${GALATA_SYSADMINCTL_BIN:-/usr/sbin/sysadminctl}"
PMSET="${GALATA_PMSET_BIN:-/usr/bin/pmset}"
DELAY="${GALATA_CONSOLE_LOCK_DELAY:-10}"

me="console-lock"
refuse() { echo "$me: REFUSED — $1" >&2; exit 1; }

CHECK=0
[[ "${1:-}" == --check ]] && CHECK=1

# screen_lock: the delay sysadminctl reports ("immediate", "5 seconds", "off").
# It writes it to standard error, after a timestamp.
screen_lock() {
    "$SYSADMINCTL" -screenLock status 2>&1 </dev/null | sed -n 's/.*screenLock delay is //p' | head -1
}

lock="$(screen_lock)"
if [[ "$lock" != immediate ]]; then
    reason="screen lock is '${lock:-unreadable}', not immediate, so a display put to sleep does not lock the session — sysadminctl -screenLock immediate -password -"
    (( CHECK )) && refuse "$reason"
    # Sleep the display anyway: it is not a lock, but it is not nothing.
    echo "$me: WARNING $reason" >&2
fi

if (( CHECK )); then
    echo "ready: screen lock is immediate; a pass sleeps the display after ${DELAY}s"
    exit 0
fi

sleep "$DELAY"
"$PMSET" displaysleepnow || refuse "\`pmset displaysleepnow\` failed"
echo "$me: $(date '+%Y-%m-%d %H:%M:%S') display put to sleep (screen lock: ${lock:-unreadable})"
