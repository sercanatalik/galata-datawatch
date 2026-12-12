#!/usr/bin/env bash
#
# The Globex closures file has not run out, and will not within 90 days
# (port-ten-signals-to-rust, design D8).
#
#   check-globex-closures.sh [--today <YYYY-MM-DD>]
#
# crates/galata-signals/data/globex-closures.toml is generated from the
# exchange calendar and states the last date it covers. Past that date the
# session rule refuses, and the figures that need a session are written
# absent. This fails 90 days before, so the file is regenerated before any
# signal is affected. A guard that fails by date is deliberate: the other
# choice is a signal that silently stops knowing its sessions.
#
# It also holds its own arithmetic: 89 days before the end must fail and 91
# must pass, whatever today is.
#
# Portable to Linux: the dates are python3's, no `date -v`, no `date -d`.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
FILE="crates/galata-signals/data/globex-closures.toml"
MARGIN_DAYS=90

today=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --today) [[ $# -ge 2 ]] || { echo "usage: check-globex-closures.sh [--today <YYYY-MM-DD>]" >&2; exit 2; }
                 today="$2"; shift 2 ;;
        *) echo "usage: check-globex-closures.sh [--today <YYYY-MM-DD>]" >&2; exit 2 ;;
    esac
done

FILE_PATH="$ROOT/$FILE" NAME="$FILE" TODAY="$today" MARGIN="$MARGIN_DAYS" exec python3 - <<'PY'
import datetime, os, re, sys

path, name, margin = os.environ["FILE_PATH"], os.environ["NAME"], int(os.environ["MARGIN"])
REGENERATE = (
    "regenerate it in galata-research: <galata-datawatch>/py/signals/.venv/bin/python "
    "scripts/write_globex_closures.py <galata-datawatch>/" + name
)

def fail(why):
    print(f"check-globex-closures: {why}", file=sys.stderr)
    sys.exit(1)

try:
    text = open(path).read()
except OSError as e:
    fail(f"{name} cannot be read: {e}")

stated = {}
for key in ("calendar", "generator", "first", "last"):
    found = re.search(rf'^{key} = "([^"]+)"$', text, re.M)
    if not found:
        fail(f"{name} states no {key}: it is generated, never typed; {REGENERATE}")
    stated[key] = found.group(1)
try:
    last = datetime.date.fromisoformat(stated["last"])
except ValueError:
    fail(f"{name}: last = {stated['last']!r} is not a date")

def runs_out(today):
    """Why the file is too near its end on `today`, or None."""
    left = (last - today).days
    if left < margin:
        return f"{name} covers closures to {last}, {left} days from {today}, under {margin}; {REGENERATE}"
    return None

# The arithmetic, held whatever today is.
if runs_out(last - datetime.timedelta(days=margin - 1)) is None:
    fail(f"the check passes {margin - 1} days before the file's end: its margin does not hold")
if runs_out(last - datetime.timedelta(days=margin + 1)) is not None:
    fail(f"the check fails {margin + 1} days before the file's end: its margin is too wide")

given = os.environ["TODAY"]
try:
    today = datetime.date.fromisoformat(given) if given else datetime.datetime.now(datetime.timezone.utc).date()
except ValueError:
    print(f"check-globex-closures: --today {given!r} is not a date", file=sys.stderr)
    sys.exit(2)
why = runs_out(today)
if why:
    fail(why)
print(f"check-globex-closures: {name} covers closures to {last}, {(last - today).days} days from {today}")
PY
