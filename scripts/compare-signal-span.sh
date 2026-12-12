#!/usr/bin/env bash
#
# One signal's two writers compared over a list of period ends
# (galata-signals-compare, port-ten-signals-to-rust).
#
#   compare-signal-span.sh <signal> --var <scratch root> --config <signals.toml>
#                          --now <ISO 8601> [--compare <binary>] [--log <dir>]
#                          [any flag of galata-signals-compare]... -- <period end>...
#
# Runs galata-signals-compare once per period end, with --asof, and prints
# one line per period and a total:
#
#   2026-12-05T09:00:00Z  agree    rows 20  largest 0e0  by floor 0
#
# With --fitted and --fitted-tolerance the line and the total also give the
# largest difference among the fitted measures, which "largest" then leaves
# out.
#
# Each comparison's own report is kept under --log (default
# <root>/compare/span), named by its period end, so a line that says "differ"
# can be read in full.
#
#   0   every period agreed             1   a period differed, or a writer failed
#   2   bad argument, or refused        3   nothing agreed: no period had rows
#
# A period both writers had nothing for is counted and named, never taken for
# agreement. Portable to Linux: no `sed -i ''`, no `stat -f`.
set -uo pipefail

usage() {
    echo "usage: compare-signal-span.sh <signal> --var <scratch root> --config <signals.toml> --now <ISO 8601> [--compare <binary>] [--log <dir>] [compare flags]... -- <period end>..." >&2
    exit 2
}

[[ $# -ge 1 && "$1" != --* ]] || usage
signal="$1"; shift
var="" log="" compare="galata-signals-compare"
pass=()
while [[ $# -gt 0 && "$1" != "--" ]]; do
    [[ $# -ge 2 ]] || usage
    case "$1" in
        --var) var="$2"; pass+=("$1" "$2") ;;
        --compare) compare="$2" ;;
        --log) log="$2" ;;
        --asof) echo "compare-signal-span.sh: the period ends follow --, not --asof" >&2; exit 2 ;;
        --*) pass+=("$1" "$2") ;;
        *) usage ;;
    esac
    shift 2
done
[[ "${1:-}" == "--" ]] || usage
shift
[[ -n "$var" && $# -ge 1 ]] || usage
log="${log:-$var/compare/span}"
mkdir -p "$log" || exit 2

agreed=0 differed=0 nothing=0 rows=0 by_floor=0 largest="0e0" fitted_largest=""
for asof in "$@"; do
    report="$log/$signal-$(printf '%s' "$asof" | tr -c 'A-Za-z0-9.-' '_').txt"
    "$compare" "$signal" "${pass[@]}" --asof "$asof" > "$report" 2>&1
    status=$?
    case "$status" in
        0) word="agree"; agreed=$((agreed + 1)) ;;
        1) word="differ"; differed=$((differed + 1)) ;;
        3) word="nothing"; nothing=$((nothing + 1)) ;;
        *)
            echo "$asof  refused (status $status): $(tail -n 1 "$report")"
            echo "compare-signal-span.sh: stopped: the comparison was refused, see $report" >&2
            exit 2
            ;;
    esac
    matched="$(awk '/^rows: /{for(i=1;i<NF;i++) if($i=="matched"){v=$(i+1); sub(",","",v); print v}}' "$report")"
    found="$(awk '/^tolerance: /{print $NF}' "$report")"
    floored="$(awk '/^floor: /{print $NF}' "$report")"
    rows=$((rows + ${matched:-0}))
    by_floor=$((by_floor + ${floored:-0}))
    largest="$(awk -v a="$largest" -v b="${found:-0}" 'BEGIN{print (b+0 > a+0) ? b : a}')"
    line="$asof  $word  rows ${matched:-0}  largest ${found:--}  by floor ${floored:-0}"
    # Measures held to a fitted tolerance (--fitted) are reported apart.
    fit="$(awk '/^fitted tolerance: /{print $NF}' "$report")"
    if [[ -n "$fit" ]]; then
        fitted_largest="$(awk -v a="${fitted_largest:-0}" -v b="$fit" 'BEGIN{print (b+0 > a+0) ? b : a}')"
        line="$line  fitted largest $fit"
    fi
    if [[ "$word" == "differ" ]]; then
        line="$line  ($(grep -c -E '^(differs|missing from|duplicate)' "$report") lines; $(grep -m 1 -E '^(differs|missing from|duplicate)|did not|ended with|had nothing to do and' "$report" | cut -c1-160))"
    fi
    echo "$line"
done

echo "total: $# period(s): $agreed agreed, $differed differed, $nothing with nothing; rows matched $rows, largest $largest, by floor $by_floor${fitted_largest:+, fitted largest $fitted_largest}"
if [[ $differed -gt 0 ]]; then
    echo "the writers differ"
    exit 1
fi
if [[ $agreed -eq 0 ]]; then
    echo "nothing agreed: no period had rows"
    exit 3
fi
echo "the writers agree on every period with rows"
