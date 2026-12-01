"""A scheduled run that cannot start in time is skipped, not left to queue.

Each schedule's deadline is shorter than its own period, so a skipped run
never overlaps the next slot, and the next slot is the retry (invariant 2).
"""

from __future__ import annotations

from tests.pool import flows_by_module

HOUR = 3600
# Seconds between slots, per schedule. A new schedule fails the test until it
# is added here, which is the point: its deadline has to be chosen.
PERIODS = {
    "5 * * * *": HOUR,
    "20 * * * *": HOUR,
    "40 * * * *": HOUR,
    "15,45 * * * *": HOUR // 2,
    "30 7 * * *": 24 * HOUR,
    "30 1 * * 0": 7 * 24 * HOUR,
}


def every_scheduled_flow_gives_up_before_its_next_slot():
    scheduled = [f for fs in flows_by_module().values() for f in fs if f.schedules]
    assert scheduled
    for flow in scheduled:
        for schedule in flow.schedules:
            period = PERIODS.get(schedule["cron"])
            assert period, f"{flow.name}: no period for {schedule['cron']!r} in this test"
            deadline = schedule.get("start_deadline") or flow.start_deadline
            assert deadline, f"{flow.name} has no start_deadline"
            assert 0 < deadline < period, f"{flow.name}: deadline {deadline}s against a period of {period}s"
