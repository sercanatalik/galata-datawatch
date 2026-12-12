#!/usr/bin/env bash
#
# A scratch root: a copy of some days of a record's tape, to compare two
# writers of a signal on (galata-signals-compare, add-signal-tape-readers).
#
#   make-scratch-root.sh <dest> --record <root> --from <YYYY-MM-DD> --to <YYYY-MM-DD>
#                        [--kinds candles,trades,...] [--whole candles,...]
#
# Copies <root>/tape/kind=<k>/date=<d>/ for each named kind and each day from
# --from to --to, both included, under the tape's SHARED hold, so a projection
# in progress is waited out and never read half-written. A kind under --whole
# is copied for every day it holds: a covariance warms up on months of
# candles, not on the day compared. It then writes the SCRATCH marker, without
# which galata-signals-compare refuses a root.
#
# A COPY, never links: the calculators only read, but a link into the record
# is one mistake from a write to it.
#
# REFUSED, and nothing made:
#   - a destination inside the record's root. That root is the folder the
#     containers share, where every file a VM has seen pins a vnode on the
#     host; and a scratch root inside the record is read by the record's own
#     tools.
#   - a destination that already holds a tape or a marker: a scratch root is
#     made once, and a second copy over it would mix two ranges.
#   - a record with no tape, or a day that is not a date.
#
# Run on the development Mac. Portable to Linux: no `sed -i ''`, no `stat -f`.
set -euo pipefail

refuse() { echo "make-scratch-root.sh: refused: $*" >&2; exit 2; }
usage() {
    echo "usage: make-scratch-root.sh <dest> --record <root> --from <YYYY-MM-DD> --to <YYYY-MM-DD> [--kinds a,b] [--whole a,b]" >&2
    exit 2
}

[[ $# -ge 1 && "$1" != --* ]] || usage
dest="$1"; shift
record="" from="" to="" kinds="candles,trades,quotes,funding,marks,signals" whole=""
while [[ $# -gt 0 ]]; do
    [[ $# -ge 2 ]] || usage
    case "$1" in
        --record) record="$2" ;;
        --from) from="$2" ;;
        --to) to="$2" ;;
        --kinds) kinds="$2" ;;
        --whole) whole="$2" ;;
        *) usage ;;
    esac
    shift 2
done
[[ -n "$record" && -n "$from" && -n "$to" ]] || usage

DEST="$dest" RECORD="$record" FROM="$from" TO="$to" KINDS="$kinds" WHOLE="$whole" exec python3 - <<'PY'
import datetime, fcntl, os, shutil, sys, time
from pathlib import Path

def refuse(why):
    print(f"make-scratch-root.sh: refused: {why}", file=sys.stderr)
    sys.exit(2)

record = Path(os.environ["RECORD"])
dest = Path(os.environ["DEST"])
tape = record / "tape"
if not tape.is_dir():
    refuse(f"{record} holds no tape/")
try:
    first = datetime.date.fromisoformat(os.environ["FROM"])
    last = datetime.date.fromisoformat(os.environ["TO"])
except ValueError as error:
    refuse(f"--from and --to are days, YYYY-MM-DD: {error}")
if last < first:
    refuse(f"--to {last} is before --from {first}")

real_record = record.resolve()
# The destination may not exist yet: resolve its nearest existing parent.
probe = dest if dest.is_absolute() else Path.cwd() / dest
real_dest = Path(os.path.realpath(probe))
if real_dest == real_record or real_record in real_dest.parents:
    refuse(f"{dest} is inside the record's root {record}: the folder the containers share, and the record's own tools read it")
if (dest / "tape").exists() or (dest / "SCRATCH").exists():
    refuse(f"{dest} already holds a tape or a marker: a scratch root is made once")

kinds = [k for k in os.environ["KINDS"].split(",") if k]
whole = [k for k in os.environ["WHOLE"].split(",") if k]
days = [first + datetime.timedelta(days=d) for d in range((last - first).days + 1)]

# The tape's shared hold (galata-segments' HOLD_FILE): a rebuild holds it
# exclusive for its whole run.
with open(tape / ".compact.lock", "a+") as hold:
    deadline = time.monotonic() + 50 * 60
    while True:
        try:
            fcntl.flock(hold.fileno(), fcntl.LOCK_SH | fcntl.LOCK_NB)
            break
        except BlockingIOError:
            if time.monotonic() > deadline:
                refuse(f"a writer held {tape} for over 50 minutes")
            time.sleep(1)
    copied = {}
    for kind in dict.fromkeys(kinds + whole):
        source = tape / f"kind={kind}"
        if not source.is_dir():
            continue
        if kind in whole:
            folders = sorted(p for p in source.glob("date=*") if p.is_dir())
        else:
            folders = [source / f"date={d}" for d in days if (source / f"date={d}").is_dir()]
        for folder in folders:
            target = dest / "tape" / f"kind={kind}" / folder.name
            target.mkdir(parents=True, exist_ok=True)
            for file in sorted(folder.glob("*.parquet")):
                # A name starting with a dot is still being written.
                if not file.name.startswith("."):
                    shutil.copy2(file, target / file.name)
                    copied[kind] = copied.get(kind, 0) + 1

if not copied:
    shutil.rmtree(dest / "tape", ignore_errors=True)
    refuse(f"{record} holds none of {', '.join(kinds + whole)} from {first} to {last}")
(dest / "SCRATCH").write_text(
    "A scratch copy of a tape, for galata-signals-compare. Not the record.\n"
    f"from: {record}\ndays: {first} to {last}\n"
    f"kinds: {', '.join(kinds)}\nwhole: {', '.join(whole) or 'none'}\n"
    f"made: {datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')}\n"
)
for kind, n in copied.items():
    print(f"{kind}: {n} segments")
print(f"scratch root at {dest}")
PY
