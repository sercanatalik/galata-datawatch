#!/usr/bin/env bash
#
# make-scratch-root.sh copies what it is asked and refuses what it must
# (add-signal-tape-readers, task 6.5).
#
# Against a small record made here: the named days of the named kinds are
# copied and no others, a `--whole` kind is copied for every day, a file
# still being written is left behind, and the marker is written. Refused,
# with nothing made: a destination inside the record's root, a destination
# that already holds a tape, and a record with no tape.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
record="$T/record"
for part in kind=quotes/date=2026-01-05 kind=quotes/date=2026-01-06 kind=quotes/date=2026-01-07 \
            kind=candles/date=2025-06-01 kind=candles/date=2026-01-06 kind=book/date=2026-01-06; do
    mkdir -p "$record/tape/$part"
    echo "$part" > "$record/tape/$part/s-1_2.parquet"
done
echo half > "$record/tape/kind=quotes/date=2026-01-06/.writing.parquet"

make() { "$ROOT/scripts/make-scratch-root.sh" "$@" > "$T/out" 2>&1; }

problems=()

make "$T/scratch" --record "$record" --from 2026-01-06 --to 2026-01-07 --kinds quotes --whole candles \
    || problems+=("a plain copy was refused: $(cat "$T/out")")
have() { [[ -f "$T/scratch/tape/$1/s-1_2.parquet" ]]; }
have kind=quotes/date=2026-01-06 || problems+=("a named day was not copied")
have kind=quotes/date=2026-01-07 || problems+=("the last named day was not copied")
if have kind=quotes/date=2026-01-05; then problems+=("a day before --from was copied"); fi
have kind=candles/date=2025-06-01 || problems+=("a --whole kind's older day was not copied")
if have kind=book/date=2026-01-06; then problems+=("a kind that was not named was copied"); fi
[[ ! -e "$T/scratch/tape/kind=quotes/date=2026-01-06/.writing.parquet" ]] \
    || problems+=("a file still being written was copied")
grep -q 'Not the record' "$T/scratch/SCRATCH" 2>/dev/null || problems+=("the marker was not written")

# Refused, and nothing made.
if make "$record/scratch" --record "$record" --from 2026-01-06 --to 2026-01-06; then
    problems+=("a destination inside the record's root was taken")
fi
[[ ! -e "$record/scratch" ]] || problems+=("a refused destination inside the record was made")
grep -q "inside the record's root" "$T/out" || problems+=("the refusal did not say the destination is inside the record")

if make "$T/scratch" --record "$record" --from 2026-01-06 --to 2026-01-06; then
    problems+=("a destination that already holds a tape was taken")
fi
grep -q 'made once' "$T/out" || problems+=("the refusal did not say a scratch root is made once")

mkdir "$T/empty"
if make "$T/other" --record "$T/empty" --from 2026-01-06 --to 2026-01-06; then
    problems+=("a record with no tape was taken")
fi
[[ ! -e "$T/other" ]] || problems+=("a scratch root was made from a record with no tape")

if make "$T/other" --record "$record" --from 2026-01-06 --to yesterday; then
    problems+=("a day that is not a date was taken")
fi
[[ ! -e "$T/other" ]] || problems+=("a scratch root was made for a day that is not a date")

if (( ${#problems[@]} )); then
    printf 'check-scratch-root-script.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-scratch-root-script.sh: ok — the named days are copied and marked, and a destination inside the record, an existing tape and a record with none are refused"
