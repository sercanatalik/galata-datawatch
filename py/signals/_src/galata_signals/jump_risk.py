"""`jump_risk`: the probability of a jump in each of the next hours (`add-jump-risk-signal`).

The forecast is galata-research's, registered and judged before it was declared
(`planning/preregistered/jump-risk.md`, run 2026-12-01): a hazard per 5-minute
bar from the hour shapes and the event windows, fitted on Binance's history.
Its verdict declares, for BTC and ETH:

- `p_jump_clock`: model K, the clock layer alone (New York's 08:30, 10:00 and
  14:00, the US cash open and close, Hong Kong's open, Globex's weekly open,
  close and break-end, 00:00/08:00/16:00 UTC, Friday 08:00);
- `p_jump`: model E, K and the sourced releases (CPI, jobs, FOMC).

It declares no size measure (the q90 failed on ETH), no state term (F did not
beat E) and no xyz perp (not decidable on the record). **The target is a jump
as judged on Binance's 5m bars**; whether Hyperliquid's own jumps follow the
same hours was not decidable. **The level runs high**, about 25% on BTC and
11% on ETH, because the expanding fit does not follow the jump rate's fall in
2024–25; the hours' order and their gaps are sound. A trailing intercept is
not registered, so none is applied.

K and E depend only on the hour and the calendar, so the forecast reads no
bars (`gr.models.hazard.forecast(..., flagged=None, sizes=False)`). The tape's
5m bars give only the run's asof. Each instrument's fits are refitted after
each whole UTC month, from the reference store, exactly as the registered
walk-forward refitted them, and kept as JSON under the record's root.

**A stale calendar is not a quiet one.** When either event source's newest
fetch is older than `calendar_days`, `p_jump` is written absent with
galata-research's reason, and `p_jump_clock` still has its value.

A signal that stops writing some `h` (H lowered) leaves its old rows answerable
in galata-markets until they leave the lookback.

Timed on 2026-12-01 against a copy of the record and the real reference store
(Binance BTC and ETH 1m from 2020): 23 s for a run that refits both instruments
for the month (flag and fit on about 7 years each), 2.8 s from the stored fits.
That run's 288 rows were accepted by `galata-signals-commit`; its highest BTC
hour was Friday 2026-12-04 13:30 UTC, the jobs report (p_jump 0.30 against the
clock's 0.17), its median about 0.06.
"""

from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl

import galata_research as gr
from galata_research import Refused

from . import jumps
from .varcov import Run, micros, stored_asof

SIGNAL = "jump_risk"
HORIZON = "1h"
MODELS = {"p_jump_clock": "K", "p_jump": "E"}
HISTORY_FROM = "2020-01-01T00:00Z"
REGISTRATION = "planning/preregistered/jump-risk.md"
KEYS = ("instruments", "model", "sourced", "sizes", "hours", "calendar_days")


@dataclass(frozen=True)
class Declared:
    """`[jump_risk.1h]`, as the registration's verdict allows it."""

    instruments: tuple[str, ...]
    sourced: bool
    hours: int
    calendar_days: float
    digest: str

    @classmethod
    def declared(cls, table: dict) -> Declared:
        unknown = sorted(set(table) - set(KEYS))
        if unknown:
            raise ValueError(f"[jump_risk.1h] has unknown keys {unknown}; it takes {', '.join(KEYS)}")
        instruments = table.get("instruments")
        if not isinstance(instruments, list) or not instruments or not all(isinstance(t, str) for t in instruments):
            raise ValueError("[jump_risk.1h] instruments must name at least one ticker")
        if len(set(instruments)) != len(instruments):
            raise ValueError(f"[jump_risk.1h] names an instrument twice: {instruments}")
        if table.get("model", "E") != "E":
            raise ValueError(f"[jump_risk.1h] model = {table.get('model')!r}: the verdict makes only E eligible (C3 failed)")
        if table.get("sizes", False) is not False:
            raise ValueError("[jump_risk.1h] sizes = true: the verdict makes no size eligible (S failed on ETH)")
        hours = table.get("hours", 72)
        if not isinstance(hours, int) or isinstance(hours, bool) or hours < 1:
            raise ValueError(f"[jump_risk.1h] hours = {hours!r}: a whole number of hours, at least 1")
        sourced = table.get("sourced", True)
        if not isinstance(sourced, bool):
            raise ValueError(f"[jump_risk.1h] sourced = {sourced!r}: true or false")
        days = table.get("calendar_days", 7)
        if isinstance(days, bool) or not isinstance(days, int | float) or days <= 0:
            raise ValueError(f"[jump_risk.1h] calendar_days = {days!r}: a positive number of days")
        digest = hashlib.sha256(json.dumps(table, sort_keys=True).encode()).hexdigest()[:16]
        return cls(tuple(instruments), sourced, hours, float(days), digest)


def fivemin() -> pl.DataFrame:
    """The tape's 5m bars: only the asof is read from them. A name a test can replace."""
    return jumps.fivemin()


def history(ticker: str, through: datetime) -> pl.DataFrame:
    """Binance's 5m returns for `ticker` from 2020 to `through`, judged as the registration judges them. A name a test can replace."""
    bars = gr.reference.candles(ticker, HISTORY_FROM, through, venues="binance-um").collect()
    if bars.height == 0:
        raise Refused(f"the reference store holds no Binance 1m bars for {ticker}")
    returns = gr.timeseries.returns(gr.timeseries.resample(bars, "5m"), kind="log")
    return gr.jumps.flag(returns)


def _month_start(at: datetime) -> datetime:
    return datetime(at.year, at.month, 1, tzinfo=UTC)


def fits(ticker: str, declared: Declared, state: Path, month: datetime, code: str) -> dict[str, gr.models.hazard.Fit]:
    """K (and E when sourced) for `ticker`, fitted through `month`'s first day: stored, or refitted and stored.

    A stored fit is used while its galata-research commit and the declaration's
    digest are this run's and it is fitted through `month`. Otherwise both are
    refitted from the reference store and written through a temporary file. A
    refit that refuses leaves the stored files as they were, unused, and
    raises the refusal for the caller to write absent rows.
    """
    wanted = ["K", "E"] if declared.sourced else ["K"]
    state.mkdir(parents=True, exist_ok=True)
    through = month.isoformat()
    out, judged = {}, None
    for model in wanted:
        path = state / f"{ticker}-{model}.json"
        if path.is_file():
            try:
                kept = json.loads(path.read_text())
                f = gr.models.hazard.Fit.from_json(kept["fit"])
                if kept["code"] == code and kept["digest"] == declared.digest and kept["through"] == through:
                    out[model] = f
                    continue
            except (OSError, ValueError, KeyError, TypeError):
                pass  # an unreadable file is refitted
        if judged is None:
            judged = history(ticker, month)
        table = gr.jumps.events(HISTORY_FROM, month, sourced=model == "E")
        f = gr.models.hazard.fit(judged, table, model=model, through=month)
        tmp = path.with_name(f".{path.name}.writing")
        tmp.write_text(json.dumps({"code": code, "digest": declared.digest, "through": through, "fit": f.to_json()}, sort_keys=True))
        os.replace(tmp, path)
        out[model] = f
    return out


def _fetched(asof: datetime) -> dict[str, str | None]:
    """Each event source's newest fetch, as a date, from its age at the asof; None for one never fetched."""
    ages = gr.jumps.calendar_age(asof)
    return {k: None if math.isinf(v) else (asof - timedelta(days=v)).date().isoformat() for k, v in ages.items()}


def _iso_micros(text: str) -> int:
    return micros(datetime.fromisoformat(text))


def compute(declared: Declared, tape: Path, run: Run) -> Run:
    frame = fivemin()
    if frame.height == 0:
        run.said.append("jump_risk: no 5m bars")
        return run
    held = frame.filter(pl.col("ticker").is_in(list(declared.instruments)))
    if held.height == 0:
        run.said.append(f"jump_risk: no 5m bars for {', '.join(declared.instruments)}")
        return run
    asof_ts = held["close_ts"].max()
    asof = micros(asof_ts)
    stored = stored_asof(tape, SIGNAL).get(HORIZON)
    if stored is not None and asof <= stored:
        run.said.append(f"jump_risk: nothing new since {asof_ts:%Y-%m-%d %H:%M}")
        return run
    ahead = asof_ts + timedelta(hours=declared.hours + 1)
    full_absent, fetched = None, None
    table = gr.jumps.events(asof_ts, ahead, sourced=False)
    if declared.sourced:
        try:
            table = gr.jumps.events(asof_ts, ahead, asof=asof_ts, calendar_days=declared.calendar_days)
            fetched = _fetched(asof_ts)
        except Refused as why:
            full_absent = str(why)
    state = tape.parent / "signals-state" / SIGNAL
    month = _month_start(asof_ts)
    written = 0
    for ticker in declared.instruments:
        try:
            got = fits(ticker, declared, state, month, run.code)
            k, e = got["K"], got.get("E")
            ahead_rows = gr.models.hazard.forecast(
                k, None, table, asof_ts, hours=declared.hours, sizes=False,
                full=e if declared.sourced and full_absent is None else None,
                full_absent=full_absent if declared.sourced else "not declared",
            )  # fmt: skip
        except Refused as why:
            run.rows.extend(_absent(ticker, asof, declared, str(why), run))
            run.said.append(f"jump_risk: {ticker} absent, {why}")
            continue
        run.rows.extend(_rows(ticker, asof, declared, k, e, ahead_rows, fetched, run))
        written += 1
    run.said.append(f"jump_risk: {written} of {len(declared.instruments)} instruments at {asof_ts:%Y-%m-%d %H:%M}, {declared.hours} hours")
    return run


def _measures(declared: Declared) -> list[str]:
    return ["p_jump_clock", "p_jump"] if declared.sourced else ["p_jump_clock"]


def _row(ticker: str, asof: int, h: int, measure: str, run: Run, *, value, absent, params: dict, fit=None) -> dict:
    return {
        "signal": SIGNAL, "horizon": HORIZON, "measure": measure, "ticker_i": ticker, "ticker_j": None, "h": h,
        "value": value, "absent": absent, "n_eff": None, "asof_micros": asof, "target_micros": asof + h * 3_600_000_000,
        "computed_micros": run.computed_micros,
        "fitted_through_micros": _iso_micros(fit.fit_through) if fit else None,
        "fit_from_micros": _iso_micros(fit.fit_from) if fit else None,
        "model": f"jump-hazard/{MODELS[measure]}", "params": json.dumps(params, sort_keys=True),
        "fitted": fit is not None, "after_gap": False, "code": run.code, "run_id": run.run_id,
    }  # fmt: skip


def _absent(ticker: str, asof: int, declared: Declared, reason: str, run: Run) -> list[dict]:
    params = {"registration": REGISTRATION}
    return [
        _row(ticker, asof, h, m, run, value=None, absent=reason, params={**params, "model": MODELS[m]})
        for h in range(1, declared.hours + 1)
        for m in _measures(declared)
    ]


def _rows(ticker, asof, declared, k, e, ahead: pl.DataFrame, fetched, run) -> list[dict]:
    rows = []
    for r in ahead.iter_rows(named=True):
        base = {"events": r["kinds"], "registration": REGISTRATION}
        rows.append(_row(ticker, asof, r["h"], "p_jump_clock", run, value=r["p_jump_clock"], absent=None, params={**base, "model": "K"}, fit=k))
        if declared.sourced:
            ok = r["p_jump"] is not None
            rows.append(_row(
                ticker, asof, r["h"], "p_jump", run, value=r["p_jump"] if ok else None, absent=None if ok else r["absent"],
                params={**base, "model": "E", **({"calendar_fetched": fetched} if ok else {})}, fit=e if ok else None,
            ))  # fmt: skip
    return rows
