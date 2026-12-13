"""Project the recent days of the archive onto the tape. Hourly.

**The tape exists only when this runs.** Capture writes the archive and never
the tape; ``galata-tape-rebuild`` is the tape's one writer. Without a cadence
the product stops at whatever date somebody last rebuilt by hand.

**A fixed window, replaced, remembered nowhere.** Each hour rebuilds **today
so far**, half-open, with ``--replace``; the night's first run, at 00:40,
rebuilds the three closed days before today as well — so a run is idempotent,
a missed hour is re-projected by the next, and nothing about *which days are
done* lives in cereyan's store (invariant 1). The closed days are rebuilt once
a night, not every hour (``project-closed-days-nightly``): a closed day does
not change between runs, and at a day's 32.7 million payloads (2026-12-05,
design/measured.md) rebuilding three of them every hour took three minutes of
the lane's four CPUs and the record's one hold each time. Today is safe to replace hourly only since ``replace-by-source``:
before it, a replacing run removed rows from receipt days it did not read, and
an hourly one would have done so every hour. This departs
from legacy, where the rebuild was the one flow that retried: it had no
``--replace``, so a range could not be redone and a missed date was a hole.

**The night's run then merges the tape's closed receipt days of candles**
(``compact-tape-candles``): capture's history walk re-files every old date's
bars each day, one segment per receipt day, and ``galata-compact
--tape-receipt-days`` folds those received more than a week ago into one per
venue and partition. It runs after the projection, inside the same hold of
the record, and well behind the three days the projection replaces.

**Venues come from the configuration**, by table name only, so declaring a
venue projects its tape without a second edit here. Every venue is attempted
before any failure is raised: one venue's broken day must not cost another
venue its tape.
"""

from __future__ import annotations

import tomllib
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from cereyan import Cron, flow, task

from . import _runner

# Hourly at :40. At 00:40 that is thirty minutes after compaction starts, and
# every hour it is clear of the watch at :05. The shared resource is what
# actually orders a run behind an overrunning compaction; the gap only makes
# waiting the unusual case. The whole four-day window took 186 s for
# hyperliquid on 2026-12-05 (design/measured.md), which is why only the 00:40
# run carries the closed days.
# Skipped if not started 30 minutes after its slot (the record held, or no
# engine), rather than left to queue: the next hour's run replaces today, so
# it is the retry; for the closed days the 00:40 run carries, the next night's
# is.
SCHEDULE = Cron("40 * * * *", timezone="UTC", start_deadline=1800)

# Two consecutive missed nights still self-heal, and a late arrival for
# yesterday is picked up on each of the next two nights. The cost is measured
# in design/measured.md ("projecting the trailing window"); the number moves
# when that measurement says so.
TRAILING_DAYS = 3

# The UTC hour whose run carries the closed days: the night's first, at 00:40,
# behind the 00:20 compaction that folds yesterday. It must be the first:
# yesterday's last twenty minutes reach the tape only by it, and the :45
# signals take the hour that closed at :00 as whole once the tape is past it
# (galata-quant-signals' `frontier::period`), so a later hour would leave 23:00 computed from
# 40 of its 60 minutes.
NIGHTLY_HOUR = 0


def nightly(now: datetime) -> bool:
    """Whether the run at ``now`` is the night's: the one that carries the
    closed days and merges the tape's closed receipt days."""
    return now.astimezone(timezone.utc).hour == NIGHTLY_HOUR


def window(now: datetime) -> tuple[date, date]:
    """The days to project, half-open: ``[today, today + 1)``, and at the
    night's run ``[today - 3, today + 1)``.

    Today so far, every hour; the three closed days too in the run of
    ``NIGHTLY_HOUR``. The moment is a parameter so the boundary is visible and
    testable. Today is open, and each hour's run replaces the whole of it; the
    last run of a day still includes that day, and the next day's first run
    carries it as a closed one. A night's run that is missed or fails leaves
    yesterday's last minutes off the tape until the next night's, which
    carries it among its three.
    """
    today = now.astimezone(timezone.utc).date()
    back = TRAILING_DAYS if nightly(now) else 0
    return today - timedelta(days=back), today + timedelta(days=1)


def declared_venues(config: str) -> list[str]:
    """The ``[venue.*]`` table names, in the file's order. Names only."""
    path = Path(config)
    with path.open("rb") as fh:
        venues = list(tomllib.load(fh).get("venue", {}))
    if not venues:
        raise _runner.BadArgument(f"{path.resolve()} declares no [venue.*] table")
    return venues


@task(retries=0)
def project_venue(config: str, venue: str, start: str, end: str) -> str:
    return _runner.run("galata-tape-rebuild", ["--replace", venue, start, end], config)


@task(retries=0)
def merge_receipt_days(config: str) -> str:
    return _runner.run("galata-compact", ["--tape-receipt-days"], config)


@flow(
    name="project-the-recent-days",
    schedule=SCHEDULE,
    max_concurrent=1,
    on_overlap="skip",
    resources={"galata-record": 1},
)
def project_the_recent_days(config: str = str(_runner.CONFIG)) -> dict[str, str]:
    now = datetime.now(timezone.utc)
    start, end = window(now)
    said: dict[str, str] = {}
    refused: list[str] = []
    for venue in declared_venues(config):
        try:
            said[venue] = project_venue(config, venue, start.isoformat(), end.isoformat())
        except _runner.Refused as refusal:
            refused.append(f"{venue}: {refusal}")
    if nightly(now):
        try:
            said["tape-receipt-days"] = merge_receipt_days(config)
        except _runner.Refused as refusal:
            refused.append(f"tape-receipt-days: {refusal}")
    if refused:
        raise _runner.Broken("\n".join(refused))
    return said
