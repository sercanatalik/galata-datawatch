#!/usr/bin/env bash
#
# Keep Apple's container system up: start it when it is stopped.
#
#   container-system-up.sh           one pass
#   container-system-up.sh --check   say whether a pass could run; starts nothing
#
# **Why it exists** (unattended-restart, design D4). Every service runs in a
# container, and run-service.sh refuses while the container system is
# stopped, which it is after a reboot until something runs
# `container system start`. Until this job existed, that something was the
# watcher's launcher (galata-watcher/scripts/run-container.sh), so the
# datawatch services came back after a reboot only because the watcher
# happened to be installed. This job makes it the deployment's own.
#
# One owner, not every launcher: run-service.sh still only refuses, and
# launchd retries it ten seconds later, by which time this has run.
#
# Installed by scripts/install-services.sh as `container-system`, from the
# watch template: once at login and every five minutes after, never kept
# alive. A pass that finds the system running says nothing, so the log holds
# only the starts.
#
# `--disable-kernel-install`: a launchd job cannot answer the prompt the first
# start asks, so the kernel is installed by hand, once (container-tools.sh,
# container_running).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/container-tools.sh
source "$ROOT/scripts/lib/container-tools.sh"
export PATH="/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin"

me="container-system-up"
refuse() { echo "$me: REFUSED — $1" >&2; exit 1; }

CHECK=0
[[ "${1:-}" == --check ]] && CHECK=1

tool="$(container_tool 2>&1)" || refuse "$tool"

if "$tool" system status >/dev/null 2>&1; then
    (( CHECK )) && echo "ready: the container system is running"
    exit 0
fi

if (( CHECK )); then
    echo "ready: the container system is stopped; a pass would start it"
    exit 0
fi

echo "$me: $(date '+%Y-%m-%d %H:%M:%S') the container system is stopped; starting it"
"$tool" system start --disable-kernel-install >/dev/null 2>&1 \
    || refuse "\`container system start\` failed — run it once by hand, so it can install its kernel"
"$tool" system status >/dev/null 2>&1 \
    || refuse "\`container system start\` returned, and the system still reports stopped"
echo "$me: the container system is up"
