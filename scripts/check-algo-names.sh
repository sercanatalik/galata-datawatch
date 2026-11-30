#!/usr/bin/env bash
#
# NO DEPLOYED ALGO IS NAMED IN THIS REPOSITORY (add-algo-runner, algo-deployment).
#
# An algo's logic is private, and so is its name: the names in a deployment's
# var/containers.conf (`algo:<name>`) say which strategies run, and this
# repository is public. Every example, fixture and test names its algos with
# placeholders. This fails if any name a containers.conf states appears, as a
# word, in a file the repository tracks.
#
#   check-algo-names.sh [check] [containers.conf] [root]
#   check-algo-names.sh plant                       for test-guards.sh
#
# With no file, the machine's own var/containers.conf where there is one, and
# else a fixture naming an algo nobody names, so CI runs the check too.

set -euo pipefail

VERB=check
if [[ $# -gt 0 ]]; then
    case "$1" in check|plant) VERB="$1"; shift ;; esac
fi
ROOT="${2:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
me="$(basename "$0")"
FIXTURE_NAME="fixture-algo-nobody-names"

if [[ "$VERB" == plant ]]; then
    # The fixture's algo named in a tracked file.
    printf '\n# %s\n' "$FIXTURE_NAME" >> "$ROOT/config/containers.conf.example"
    echo "planted in $ROOT/config/containers.conf.example" >&2
    exit 0
fi

CONF="${1:-}"
if [[ -z "$CONF" ]]; then
    if [[ -f "$ROOT/var/containers.conf" ]]; then
        CONF="$ROOT/var/containers.conf"
    else
        CONF="$(mktemp)"
        trap 'rm -f "$CONF"' EXIT
        printf 'algo:%s  1  256M\n' "$FIXTURE_NAME" > "$CONF"
    fi
fi
[[ -f "$CONF" ]] || { echo "$me: no $CONF" >&2; exit 2; }

names="$(awk '$1 ~ /^algo:/ { sub(/^algo:/, "", $1); print $1 }' "$CONF")"
if [[ -z "$names" ]]; then
    echo "$me: ok — $CONF states no algo"
    exit 0
fi

# The files the repository tracks: git's list where this is a checkout, else
# every file outside var/, target/ and .git.
if git -C "$ROOT" rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    files="$(git -C "$ROOT" ls-files)"
else
    files="$(cd "$ROOT" && find . -type f -not -path './var/*' -not -path './target/*' -not -path './.git/*' | sed 's|^\./||')"
fi
[[ -n "$files" ]] || { echo "$me: no file to search under $ROOT — refusing to pass on nothing" >&2; exit 2; }
# This check names its own fixture's algo, and is no deployment's.
files="$(printf '%s\n' "$files" | grep -vx 'scripts/check-algo-names.sh' || true)"

fails=0
while read -r name; do
    [[ -n "$name" ]] || continue
    found="$(cd "$ROOT" && printf '%s\n' "$files" | while read -r f; do
        [[ -f "$f" ]] && grep -l -w -F -- "$name" "$f" 2>/dev/null || true
    done)"
    if [[ -n "$found" ]]; then
        echo "$me: the algo $name, which $CONF states, is named in: $(printf '%s' "$found" | paste -sd ' ' -)" >&2
        fails=$((fails + 1))
    fi
done <<< "$names"

if (( fails > 0 )); then exit 1; fi
echo "$me: ok — no algo $CONF states is named in a tracked file"
