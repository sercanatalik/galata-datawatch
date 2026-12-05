"""The window — today each hour, the closed days nightly — and the venues it is projected for."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import pytest

from flows import _runner, project
from flows.project import nightly, project_the_recent_days, window


def an_hours_window_is_today_so_far():
    start, end = window(datetime(2026, 9, 24, 13, 40, tzinfo=timezone.utc))
    assert (start, end) == (date(2026, 9, 24), date(2026, 9, 25))


def the_nights_run_carries_the_three_closed_days():
    assert window(datetime(2026, 9, 25, 0, 40, tzinfo=timezone.utc)) == (
        date(2026, 9, 22),
        date(2026, 9, 26),
    )
    # and only that hour's: the next is today alone again
    assert window(datetime(2026, 9, 25, 1, 40, tzinfo=timezone.utc)) == (
        date(2026, 9, 25),
        date(2026, 9, 26),
    )


def the_last_run_of_the_day_still_includes_that_day():
    assert window(datetime(2026, 9, 24, 23, 40, tzinfo=timezone.utc)) == (
        date(2026, 9, 24),
        date(2026, 9, 25),
    )
    # and the next day's first run carries it as a closed day
    assert window(datetime(2026, 9, 25, 0, 40, tzinfo=timezone.utc))[0] <= date(2026, 9, 24)


def the_window_is_taken_in_utc():
    # 23:30 on the 23rd in New York is already the 24th in UTC, at 03:30:
    # today alone, the 24th.
    from datetime import timedelta
    new_york = timezone(timedelta(hours=-4))
    assert window(datetime(2026, 9, 23, 23, 30, tzinfo=new_york)) == (
        date(2026, 9, 24),
        date(2026, 9, 25),
    )
    # 20:40 in New York is 00:40 UTC: the night's run.
    assert window(datetime(2026, 9, 24, 20, 40, tzinfo=new_york)) == (
        date(2026, 9, 22),
        date(2026, 9, 26),
    )


@pytest.fixture
def by_day(monkeypatch):
    """A daytime run, so the hour the suite runs at cannot change what a flow
    run asks."""
    monkeypatch.setattr(project, "nightly", lambda now: False)


def the_night_is_the_nightly_hour_in_utc():
    assert project.NIGHTLY_HOUR == 0
    new_york = timezone(timedelta(hours=-4))
    assert nightly(datetime(2026, 9, 25, 0, 40, tzinfo=timezone.utc))
    assert nightly(datetime(2026, 9, 24, 20, 40, tzinfo=new_york))
    assert not nightly(datetime(2026, 9, 25, 1, 40, tzinfo=timezone.utc))


def the_nights_run_merges_the_tapes_closed_receipt_days(tools, config, monkeypatch):
    monkeypatch.setattr(project, "nightly", lambda now: True)
    tools.exits("galata-tape-rebuild", 0)
    tools.exits("galata-compact", 0)
    said = project_the_recent_days(str(config))
    [call] = tools.calls("galata-compact")
    assert call["argv"] == ["--tape-receipt-days"]
    assert "tape-receipt-days" in said


def an_hours_run_merges_nothing(tools, config, by_day):
    tools.exits("galata-tape-rebuild", 0)
    tools.exits("galata-compact", 0)
    project_the_recent_days(str(config))
    assert tools.calls("galata-compact") == []


def a_merge_that_fails_fails_the_night_after_every_venue_is_projected(tools, config, monkeypatch):
    monkeypatch.setattr(project, "nightly", lambda now: True)
    tools.exits("galata-tape-rebuild", 0)
    tools.exits("galata-compact", 1)
    with pytest.raises(_runner.Broken, match="tape-receipt-days"):
        project_the_recent_days(str(config))
    assert len(tools.calls("galata-tape-rebuild")) == 1


def the_projection_replaces_its_window(tools, config, monkeypatch, by_day):
    monkeypatch.setattr(project, "window", lambda now: (date(2026, 9, 21), date(2026, 9, 24)))
    tools.exits("galata-tape-rebuild", 0)
    project_the_recent_days(str(config))
    [call] = tools.calls("galata-tape-rebuild")
    assert call["argv"] == ["--replace", "hyperliquid", "2026-09-21", "2026-09-24"]


def every_declared_venue_is_projected_even_after_one_fails(tools, tmp_path, by_day):
    config = tmp_path / "two.toml"
    config.write_text("[venue.hyperliquid]\n\n[venue.rh-chain]\n")
    tools.exits("galata-tape-rebuild", 1, 0)
    with pytest.raises(_runner.Broken, match="hyperliquid"):
        project_the_recent_days(str(config))
    venues = [call["argv"][1] for call in tools.calls("galata-tape-rebuild")]
    assert venues == ["hyperliquid", "rh-chain"]


def no_declared_venue_is_a_refusal(tools, tmp_path, by_day):
    config = tmp_path / "none.toml"
    config.write_text('[paths]\narchive = "var/archive"\n')
    tools.exits("galata-tape-rebuild", 0)
    with pytest.raises(_runner.BadArgument, match=r"declares no \[venue"):
        project_the_recent_days(str(config))
    assert tools.calls("galata-tape-rebuild") == []
