# What an unattended restart needs of this Mac itself (unattended-restart),
# read the same way by `install-services.sh --status` and by boot-report.sh.
#
#   host_state    one "name<TAB>verdict" line per setting; a verdict is
#                 `ok: ...` or `NO: ...` with what to do
#
# Each is a setting a person makes, and none can be made from here: they take
# the admin password or the user's.
#
#   automatic login        without it, nothing in ~/Library/LaunchAgents runs
#                          after a reboot until someone logs in
#   screen lock            console-lock.sh locks the console by sleeping the
#                          display, which locks only when this is immediate
#   restart after power    without it, a Mac switched off by a power cut
#                          stays off when the power returns
#
# GALATA_LOGINWINDOW_PLIST and GALATA_PMSET_BIN move what is read, for a test.

host_state() {
    local root="${ROOT:?host_state needs ROOT}" me who said restart
    me="$(id -un)"

    # `defaults` is macOS's; GALATA_DEFAULTS_BIN lets the guard, which also
    # runs on Linux, read a file of its own instead.
    if who="$("${GALATA_DEFAULTS_BIN:-defaults}" read "${GALATA_LOGINWINDOW_PLIST:-/Library/Preferences/com.apple.loginwindow}" autoLoginUser 2>/dev/null)"; then
        if [[ "$who" == "$me" ]]; then
            printf 'automatic login\tok: as %s\n' "$who"
        else
            printf 'automatic login\tNO: it logs in as %s, and these agents are %s'"'"'s — System Settings > Users & Groups > Automatically log in as %s\n' "$who" "$me" "$me"
        fi
    else
        printf 'automatic login\tNO: off, so after a reboot nothing here runs until someone logs in — System Settings > Users & Groups > Automatically log in as %s\n' "$me"
    fi

    if said="$("$root/scripts/console-lock.sh" --check 2>&1)"; then
        printf 'screen lock\tok: immediate\n'
    else
        printf 'screen lock\tNO: %s\n' "${said#*: REFUSED — }"
    fi

    restart="$("${GALATA_PMSET_BIN:-/usr/bin/pmset}" -g 2>/dev/null | awk '$1 == "autorestart" { print $2; exit }')"
    if [[ "$restart" == 1 ]]; then
        printf 'restart after power loss\tok: on\n'
    else
        [[ -n "$restart" ]] && restart=off || restart=unreadable
        printf 'restart after power loss\tNO: %s — sudo pmset -a autorestart 1\n' "$restart"
    fi
}
