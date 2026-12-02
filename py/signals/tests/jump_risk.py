"""`jump_risk`: the registered forecast, declared as its verdict allows, on a synthetic history and a short tape."""

from __future__ import annotations

import json
import math
import random
from datetime import UTC, date, datetime, timedelta

import polars as pl
import pytest

import galata_research as gr
from galata_signals import jump_risk, schema, varcov

UTC_DT = pl.Datetime("us", "UTC")
# History: 2025-08-04 to 2025-12-01, so the December fit has 17 weeks. Asof: Friday 2025-12-05 20:10 UTC (EST).
HISTORY = (datetime(2025, 8, 4, tzinfo=UTC), datetime(2025, 12, 1, tzinfo=UTC))
ASOF = datetime(2025, 12, 5, 20, 10, tzinfo=UTC)
DECLARED = {"instruments": ["BTC", "ETH"], "model": "E", "sourced": True, "sizes": False, "hours": 72, "calendar_days": 7}


def _judged(ticker: str, start: datetime, end: datetime, seed: int) -> pl.DataFrame:
    """Gaussian 5m returns with a jump every few days and an echo after most, judged as the registration judges."""
    rng = random.Random(seed)
    rows, ts = [], start
    while ts < end:
        rows.append({"ticker": ticker, "ts": ts, "close_ts": ts + timedelta(minutes=5), "return": rng.gauss(0, 1e-3)})
        ts += timedelta(minutes=5)
    frame = pl.DataFrame(rows, schema={"ticker": pl.String, "ts": UTC_DT, "close_ts": UTC_DT, "return": pl.Float64})
    planted = {start + timedelta(days=2 * i, hours=13, minutes=30): 0.02 for i in range((end - start).days // 2)}
    planted |= {t + timedelta(minutes=50): -0.015 for i, t in enumerate(list(planted)) if i % 2}
    jumps = pl.DataFrame({"ts": list(planted), "_j": list(planted.values())}, schema={"ts": UTC_DT, "_j": pl.Float64})
    frame = frame.join(jumps, on="ts", how="left").with_columns(pl.coalesce("_j", "return").alias("return")).drop("_j")
    return gr.jumps.flag(frame)


@pytest.fixture(scope="module")
def histories():
    return {"BTC": _judged("BTC", *HISTORY, seed=1), "ETH": _judged("ETH", *HISTORY, seed=2), "NEW": _judged("NEW", HISTORY[1] - timedelta(days=60), HISTORY[1], seed=3)}


def _calendar(folder, fetched: datetime):
    """A reference store's event calendar: a CPI release in the forecast's week, fetched at `fetched`."""
    from galata_research.reference import _events

    folder.mkdir(parents=True, exist_ok=True)
    rows = [
        {"source": "bls", "event": "cpi", "date": date(2025, 10, 15), "ts": datetime(2025, 10, 15, 12, 30, tzinfo=UTC), "scheduled": True, "detail": None, "url": "u"},
        {"source": "bls", "event": "cpi", "date": date(2025, 12, 8), "ts": datetime(2025, 12, 8, 13, 30, tzinfo=UTC), "scheduled": True, "detail": None, "url": "u"},
        {"source": "fomc", "event": "fomc", "date": date(2025, 10, 29), "ts": datetime(2025, 10, 29, 18, 0, tzinfo=UTC), "scheduled": True, "detail": None, "url": "f"},
    ]  # fmt: skip
    pl.DataFrame(rows, schema=_events.SCHEMA).write_parquet(folder / "events.parquet")
    pl.DataFrame({"url": [_events.FOMC_CALENDAR, _events.BLS_SCHEDULE["cpi"]], "fetched_at_recv": [fetched, fetched]}).write_parquet(folder / "sources.parquet")


@pytest.fixture
def setup(tmp_path, monkeypatch, histories):
    """A tape whose last 5m bar closes at ASOF, 9 days of it; a reference store fetched the day before; the history counted."""
    monkeypatch.setenv("GALATA_REFERENCE", str(tmp_path / "reference"))
    _calendar(tmp_path / "reference" / "events", ASOF - timedelta(days=1))
    asked: list[str] = []

    def history(ticker, through):
        asked.append(ticker)
        if ticker not in histories:
            raise gr.Refused(f"the reference store holds no Binance 1m bars for {ticker}")
        return histories[ticker].filter(pl.col("close_ts") <= through)

    monkeypatch.setattr(jump_risk, "history", history)
    bars = [{"ticker": t, "ts": ASOF - timedelta(minutes=5 * (i + 1)), "close_ts": ASOF - timedelta(minutes=5 * i)} for t in ("BTC", "ETH") for i in range(9 * 288)]
    monkeypatch.setattr(jump_risk, "fivemin", lambda: pl.DataFrame(bars, schema={"ticker": pl.String, "ts": UTC_DT, "close_ts": UTC_DT}))
    tape = tmp_path / "var" / "tape"
    tape.mkdir(parents=True)
    return tape, asked


def _run(tape, table=None, computed=None):
    declared = jump_risk.Declared.declared(table or DECLARED)
    run = varcov.Run(computed_micros=computed or varcov.micros(ASOF) + 60_000_000, code="abc1234", signal="jump_risk")
    return jump_risk.compute(declared, tape, run)


# ---- the declaration ----------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("change", "said"),
    [
        ({"extra": 1}, "unknown keys"),
        ({"hours": 0}, "at least 1"),
        ({"instruments": ["BTC", "BTC"]}, "twice"),
        ({"model": "F"}, "only E"),
        ({"sizes": True}, "no size"),
        ({"calendar_days": 0}, "positive"),
    ],
)
def every_declaration_the_verdict_does_not_allow_is_refused(change, said):
    with pytest.raises(ValueError, match=said):
        jump_risk.Declared.declared({**DECLARED, **change})


def the_declared_table_parses():
    d = jump_risk.Declared.declared(DECLARED)
    assert (d.instruments, d.sourced, d.hours, d.calendar_days) == (("BTC", "ETH"), True, 72, 7.0)


def the_cli_refuses_an_undeclared_model(tmp_path):
    from galata_signals import __main__ as cli

    (tmp_path / "tape").mkdir()
    config = tmp_path / "signals.toml"
    config.write_text('[jump_risk.1h]\ninstruments = ["BTC"]\nmodel = "F"\n')
    assert cli.main(["jump_risk", "--var", str(tmp_path), "--out", str(tmp_path / "o.arrow"), "--config", str(config)]) == cli.BAD_ARGUMENT
    assert cli.main(["jump_risk", "--var", str(tmp_path), "--out", str(tmp_path / "o.arrow"), "--asof", "2025-12-05T20:10Z"]) == cli.BAD_ARGUMENT


# ---- the rows -----------------------------------------------------------------------------------


def a_run_writes_two_measures_for_every_hour_and_instrument(setup, tmp_path):
    tape, _ = setup
    rows = _run(tape).rows
    assert len(rows) == 2 * 72 * 2
    assert {r["measure"] for r in rows} == {"p_jump_clock", "p_jump"}
    assert {r["ticker_i"] for r in rows} == {"BTC", "ETH"}
    first = [r for r in rows if r["h"] == 1]
    assert {r["target_micros"] - r["asof_micros"] for r in first} == {3_600_000_000}
    assert all(r["value"] is not None and 0 < r["value"] < 1 for r in rows)
    assert {r["model"] for r in rows} == {"jump-hazard/K", "jump-hazard/E"}
    assert all(r["fitted_through_micros"] == varcov.micros(HISTORY[1]) for r in rows)
    schema.write(rows, tmp_path / "out.arrow")  # the schema accepts every row


def the_sunday_reopen_is_named_in_its_hours_params(setup):
    tape, _ = setup
    rows = _run(tape).rows
    # Friday 20:10 UTC + 51 h = Sunday 23:10: the hour (22:10, 23:10] holds Globex's 23:00 UTC reopen (EST).
    reopen = [r for r in rows if r["ticker_i"] == "BTC" and r["measure"] == "p_jump_clock" and r["h"] == 51]
    assert "globex_open" in json.loads(reopen[0]["params"])["events"]
    cpi = [r for r in rows if r["ticker_i"] == "BTC" and r["measure"] == "p_jump" and "cpi" in json.loads(r["params"])["events"]]
    assert cpi and json.loads(cpi[0]["params"])["calendar_fetched"]["bls"] == "2025-12-04"


def a_stale_calendar_leaves_p_jump_absent_and_the_clock_standing(setup, tmp_path):
    tape, _ = setup
    _calendar(tmp_path / "reference" / "events", ASOF - timedelta(days=9))
    rows = _run(tape).rows
    p = [r for r in rows if r["measure"] == "p_jump"]
    clock = [r for r in rows if r["measure"] == "p_jump_clock"]
    assert all(r["value"] is None and "allowance 7 days" in r["absent"] for r in p)
    assert all(r["value"] is not None for r in clock)


def a_short_tape_still_forecasts_and_a_thin_history_is_absent(setup):
    tape, _ = setup
    rows = _run(tape, {**DECLARED, "instruments": ["BTC", "NEW"]}).rows
    new = [r for r in rows if r["ticker_i"] == "NEW"]
    btc = [r for r in rows if r["ticker_i"] == "BTC"]
    assert new and all(r["value"] is None and "weeks" in r["absent"] for r in new)
    assert btc and all(r["value"] is not None for r in btc)  # 9 days of tape are enough: no bars are read


def no_size_and_no_state_row_is_written(setup):
    tape, _ = setup
    rows = _run(tape).rows
    assert not any("size" in r["measure"] for r in rows)
    assert all("pool" not in json.loads(r["params"]) for r in rows)


def a_clock_only_declaration_writes_no_p_jump(setup):
    tape, _ = setup
    rows = _run(tape, {**DECLARED, "sourced": False}).rows
    assert {r["measure"] for r in rows} == {"p_jump_clock"} and len(rows) == 72 * 2


def nothing_new_is_said_when_the_asof_is_stored(setup, tmp_path, monkeypatch):
    tape, _ = setup
    monkeypatch.setattr(jump_risk, "stored_asof", lambda *_: {"1h": varcov.micros(ASOF)})
    run = _run(tape)
    assert run.rows == [] and "nothing new" in run.said[-1]


# ---- the fit store ------------------------------------------------------------------------------


def the_fit_is_made_once_a_month_and_kept(setup):
    tape, asked = setup
    _run(tape)
    assert asked == ["BTC", "ETH"]  # each history read once for K and E
    state = tape.parent / "signals-state" / "jump_risk"
    assert sorted(p.name for p in state.iterdir()) == ["BTC-E.json", "BTC-K.json", "ETH-E.json", "ETH-K.json"]
    _run(tape, computed=varcov.micros(ASOF) + 120_000_000)
    assert asked == ["BTC", "ETH"], "the same month reuses the stored fits"
    _run(tape, {**DECLARED, "hours": 24})
    assert asked == ["BTC", "ETH", "BTC", "ETH"], "a changed declaration refits"


def a_new_month_refits(setup, monkeypatch):
    tape, asked = setup
    _run(tape)
    state = tape.parent / "signals-state" / "jump_risk"
    kept = json.loads((state / "BTC-K.json").read_text())
    kept["through"] = datetime(2025, 11, 1, tzinfo=UTC).isoformat()  # last month's
    (state / "BTC-K.json").write_text(json.dumps(kept))
    _run(tape)
    assert asked == ["BTC", "ETH", "BTC"]


def a_failed_refit_is_absent_for_that_instrument_alone(setup, monkeypatch):
    tape, _ = setup
    real = jump_risk.history

    def failing(ticker, through):
        if ticker == "ETH":
            raise gr.Refused("the reference store holds no Binance 1m bars for ETH")
        return real(ticker, through)

    monkeypatch.setattr(jump_risk, "history", failing)
    rows = _run(tape).rows
    assert all(r["value"] is None and "no Binance" in r["absent"] for r in rows if r["ticker_i"] == "ETH")
    assert all(r["value"] is not None for r in rows if r["ticker_i"] == "BTC")
    assert not math.isnan(sum(r["value"] for r in rows if r["ticker_i"] == "BTC"))


# ---- the addendum's tickers (evaluate-jump-risk-for-xyz-perps) ----------------------------------

ADDED = {
    **DECLARED,
    "xyz": ["GOLD", "NVDA"],
    "transfer": ["HYPE"],
    "layers": {"GOLD": ["p_jump_clock", "p_jump"], "NVDA": ["p_jump_clock"], "HYPE": ["p_jump_clock", "p_jump"]},
}
VERDICTS = {"GOLD": ("p_jump_clock", "p_jump"), "NVDA": ("p_jump_clock",), "HYPE": ("p_jump_clock", "p_jump")}


@pytest.fixture(scope="module")
def tapes():
    start = datetime(2025, 9, 1, tzinfo=UTC)  # judged from October: 28 days precede it
    return {t: _judged(t, start, ASOF + timedelta(days=10), seed=s) for t, s in (("GOLD", 4), ("NVDA", 5), ("HYPE", 6))}


@pytest.fixture
def added(setup, monkeypatch, tapes):
    tape, asked = setup
    monkeypatch.setattr(jump_risk, "RECORDED", dict(VERDICTS))
    read: list[tuple[str, datetime]] = []

    def tape_history(ticker, through):
        read.append((ticker, through))
        return tapes[ticker].filter(pl.col("close_ts") <= through)

    monkeypatch.setattr(jump_risk, "tape_history", tape_history)
    return tape, asked, read


def _asof(monkeypatch, at: datetime):
    bars = [{"ticker": "BTC", "ts": at - timedelta(minutes=5), "close_ts": at}]
    monkeypatch.setattr(jump_risk, "fivemin", lambda: pl.DataFrame(bars, schema={"ticker": pl.String, "ts": UTC_DT, "close_ts": UTC_DT}))


@pytest.mark.parametrize(
    ("change", "said"),
    [
        ({"xyz": ["AMD"], "layers": {"AMD": ["p_jump_clock"]}}, "AMD has no recorded verdict"),
        ({"xyz": ["NVDA"], "layers": {"NVDA": ["p_jump_clock", "p_jump"]}}, "did not make eligible"),
        ({"xyz": ["SOL"], "layers": {"SOL": ["p_jump_clock"]}}, "no registered oracle schedule"),
        ({"xyz": ["GOLD"]}, "layers.GOLD"),
        ({"xyz": ["GOLD"], "layers": {"GOLD": ["p_jump_clock"], "CL": ["p_jump_clock"]}}, "not declared under xyz or transfer"),
        ({"instruments": ["BTC"], "transfer": ["HYPE"], "layers": {"HYPE": ["p_jump_clock"]}}, "both must be instruments"),
        ({"transfer": ["SOL"], "layers": {"SOL": ["p_jump_clock"]}}, "the addendum registers HYPE"),
        ({"xyz": ["BTC"], "layers": {"BTC": ["p_jump_clock"]}}, "under two rules"),
        ({"sourced": False, "xyz": ["GOLD"], "layers": {"GOLD": ["p_jump_clock", "p_jump"]}}, "layers.GOLD"),
    ],
)
def every_added_ticker_the_recorded_verdict_does_not_allow_is_refused(monkeypatch, change, said):
    monkeypatch.setattr(jump_risk, "RECORDED", dict(VERDICTS))
    with pytest.raises(ValueError, match=said):
        jump_risk.Declared.declared({**DECLARED, **change})


def no_added_ticker_can_be_declared_before_a_verdict_is_recorded():
    assert jump_risk.RECORDED == {}  # the addendum's span ends 2027-03-01; nothing is recorded before
    with pytest.raises(ValueError, match="GOLD has no recorded verdict"):
        jump_risk.Declared.declared({**DECLARED, "xyz": ["GOLD"], "layers": {"GOLD": ["p_jump_clock"]}})


def every_added_ticker_writes_its_declared_layers_only(added, tmp_path):
    tape, _, _ = added
    rows = _run(tape, ADDED).rows
    by = {(t, m): [r for r in rows if r["ticker_i"] == t and r["measure"] == m] for t in ("BTC", "ETH", "GOLD", "NVDA", "HYPE") for m in ("p_jump_clock", "p_jump")}
    assert all(len(by[(t, m)]) == 72 for t in ("BTC", "ETH", "GOLD", "HYPE") for m in ("p_jump_clock", "p_jump"))
    assert len(by[("NVDA", "p_jump_clock")]) == 72 and not by[("NVDA", "p_jump")]
    assert all(r["value"] is not None and 0 < r["value"] < 1 for r in rows)
    nvda, hype = json.loads(by[("NVDA", "p_jump_clock")][0]["params"]), json.loads(by[("HYPE", "p_jump")][0]["params"])
    assert nvda["rule"] == "xyz" and nvda["schedule"] == "us_equity_24_5"
    assert hype["rule"] == "transfer" and hype["base"] == "BTC+ETH" and hype["alpha_through"] == "2025-12-05T00:00:00+00:00"
    assert by[("GOLD", "p_jump")][0]["fitted_through_micros"] == varcov.micros(datetime(2025, 12, 1, tzinfo=UTC))  # Monday's
    schema.write(rows, tmp_path / "out.arrow")


def an_xyz_fit_is_made_once_a_week_and_no_bar_is_read_between(added, monkeypatch):
    tape, _, read = added
    _run(tape, ADDED)
    assert {(t, w) for t, w in read if t != "HYPE"} == {("GOLD", datetime(2025, 12, 1, tzinfo=UTC)), ("NVDA", datetime(2025, 12, 1, tzinfo=UTC))}
    read.clear()
    _asof(monkeypatch, datetime(2025, 12, 6, 10, 10, tzinfo=UTC))  # Saturday, the same week
    _run(tape, ADDED)
    assert not [t for t, _ in read if t != "HYPE"], "a run inside the week reads no xyz bar"
    _asof(monkeypatch, datetime(2025, 12, 8, 0, 10, tzinfo=UTC))  # the next Monday
    rows = _run(tape, ADDED).rows
    assert ("GOLD", datetime(2025, 12, 8, tzinfo=UTC)) in read
    assert {r["fitted_through_micros"] for r in rows if r["ticker_i"] == "GOLD"} == {varcov.micros(datetime(2025, 12, 8, tzinfo=UTC))}


def the_hype_level_is_refitted_once_a_day_and_the_pairs_fits_stay_for_the_month(added, monkeypatch):
    tape, asked, read = added
    _run(tape, ADDED)
    fitted = list(asked)
    assert [t for t, _ in read].count("HYPE") == 1
    _asof(monkeypatch, datetime(2025, 12, 5, 22, 10, tzinfo=UTC))  # later the same day
    _run(tape, ADDED)
    assert [t for t, _ in read].count("HYPE") == 1, "the same day's α is kept"
    _asof(monkeypatch, datetime(2025, 12, 6, 0, 10, tzinfo=UTC))  # the next day
    rows = _run(tape, ADDED).rows
    assert ("HYPE", datetime(2025, 12, 6, tzinfo=UTC)) in read
    assert asked == fitted, "BTC's and ETH's fits, and so HYPE's base, are not refitted mid-month"
    assert {json.loads(r["params"])["alpha_through"] for r in rows if r["ticker_i"] == "HYPE"} == {"2025-12-06T00:00:00+00:00"}


def a_short_tape_is_absent_and_the_pair_still_stands(added, monkeypatch, tapes):
    tape, _, _ = added

    def short(ticker, through):  # two weeks of judged tape before the week, and 12 days before HYPE's day
        days = 14 if ticker != "HYPE" else 12
        return tapes[ticker].filter((pl.col("close_ts") <= through) & (pl.col("ts") >= through - timedelta(days=days)))

    monkeypatch.setattr(jump_risk, "tape_history", short)
    rows = _run(tape, ADDED).rows
    assert all(r["value"] is None and "needs 4" in r["absent"] for r in rows if r["ticker_i"] in ("GOLD", "NVDA"))
    assert all(r["value"] is None and "α needs 30" in r["absent"] for r in rows if r["ticker_i"] == "HYPE")
    assert all(r["value"] is not None for r in rows if r["ticker_i"] in ("BTC", "ETH"))
