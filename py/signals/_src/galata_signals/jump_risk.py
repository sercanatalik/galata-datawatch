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
KEYS = ("instruments", "model", "sourced", "sizes", "hours", "calendar_days", "xyz", "transfer", "layers")
#: The tickers fitted on the tape under the addendum of 2026-12-02 (`evaluate-jump-risk-for-xyz-perps`).
TAPE_FROM = "2026-11-01T00:00Z"
TRANSFER_TICKERS = ("HYPE",)
#: The addendum's recorded verdicts: ticker → the layers it made eligible. **Only a ticker here can be
#: declared, and only for these layers.** Filled from the registration's "Addendum results" once its
#: span (2027-02-01 to 03-01) has ended and the verdict is appended; empty until then.
RECORDED: dict[str, tuple[str, ...]] = {}


@dataclass(frozen=True)
class Declared:
    """`[jump_risk.1h]`, as the registration's verdict allows it."""

    instruments: tuple[str, ...]
    sourced: bool
    hours: int
    calendar_days: float
    digest: str
    xyz: tuple[str, ...] = ()
    transfer: tuple[str, ...] = ()
    layers: tuple[tuple[str, tuple[str, ...]], ...] = ()

    def measures(self, ticker: str) -> list[str]:
        """The measures written for `ticker`: both (or the clock alone) for BTC and ETH, its declared layers for an added one."""
        for t, layers in self.layers:
            if t == ticker:
                return list(layers)
        return _measures(self)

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
        xyz, transfer, layers = _added(table, instruments, sourced)
        return cls(tuple(instruments), sourced, hours, float(days), digest, xyz, transfer, layers)


def _names(table: dict, key: str) -> tuple[str, ...]:
    got = table.get(key, [])
    if not isinstance(got, list) or not all(isinstance(t, str) for t in got):
        raise ValueError(f"[jump_risk.1h] {key} must be a list of tickers")
    if len(set(got)) != len(got):
        raise ValueError(f"[jump_risk.1h] {key} names a ticker twice: {got}")
    return tuple(got)


def _added(table: dict, instruments: list[str], sourced: bool) -> tuple[tuple[str, ...], tuple[str, ...], tuple]:
    """`xyz`, `transfer` and `layers`, refused unless the addendum's recorded verdict allows each ticker and layer."""
    xyz, transfer = _names(table, "xyz"), _names(table, "transfer")
    both = set(xyz) & set(transfer) | (set(xyz) | set(transfer)) & set(instruments)
    if both:
        raise ValueError(f"[jump_risk.1h] {sorted(both)} declared under two rules")
    for t in xyz:
        if t not in gr.calendar.XYZ_SCHEDULES:
            raise ValueError(f"[jump_risk.1h] xyz names {t}, which has no registered oracle schedule")
    for t in transfer:
        if t not in TRANSFER_TICKERS:
            raise ValueError(f"[jump_risk.1h] transfer names {t}; the addendum registers {', '.join(TRANSFER_TICKERS)}")
    if transfer and not {"BTC", "ETH"} <= set(instruments):
        raise ValueError("[jump_risk.1h] transfer takes the BTC and ETH mean: both must be instruments")
    layers = table.get("layers", {})
    if not isinstance(layers, dict):
        raise ValueError("[jump_risk.1h] layers must be a table of ticker = [measures]")
    stray = sorted(set(layers) - set(xyz) - set(transfer))
    if stray:
        raise ValueError(f"[jump_risk.1h] layers names {stray}, which are not declared under xyz or transfer")
    allowed = ["p_jump_clock", "p_jump"] if sourced else ["p_jump_clock"]
    out = []
    for t in xyz + transfer:
        if t not in RECORDED:
            raise ValueError(f"[jump_risk.1h] {t} has no recorded verdict in the registration's addendum: it cannot be declared")
        got = layers.get(t)
        if not isinstance(got, list) or not got or not all(m in allowed for m in got) or len(set(got)) != len(got):
            raise ValueError(f"[jump_risk.1h] layers.{t} = {got!r}: a list of {allowed}")
        beyond = sorted(set(got) - set(RECORDED[t]))
        if beyond:
            raise ValueError(f"[jump_risk.1h] layers.{t} declares {beyond}, which its recorded verdict did not make eligible")
        out.append((t, tuple(m for m in allowed if m in got)))
    return xyz, transfer, tuple(out)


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


def _stored(path: Path, want: dict) -> gr.models.hazard.Fit | None:
    """The fit kept at `path` if every field of `want` (code, digest, through, ...) is what it was kept with."""
    if not path.is_file():
        return None
    try:
        kept = json.loads(path.read_text())
        f = gr.models.hazard.Fit.from_json(kept["fit"])
    except (OSError, ValueError, KeyError, TypeError):
        return None  # an unreadable file is refitted
    return f if all(kept.get(k) == v for k, v in want.items()) else None


def _keep(path: Path, want: dict, f: gr.models.hazard.Fit) -> None:
    tmp = path.with_name(f".{path.name}.writing")
    tmp.write_text(json.dumps({**want, "fit": f.to_json()}, sort_keys=True))
    os.replace(tmp, path)


def tape_history(ticker: str, through: datetime) -> pl.DataFrame:
    """`ticker`'s 5m returns on the tape from `TAPE_FROM` to `through`, judged as the addendum's evaluation judges them. A name a test can replace."""
    bars = gr.market.candles([ticker], "1m", TAPE_FROM, through).collect()
    if bars.height == 0:
        raise Refused(f"the tape holds no 1m bars for {ticker}")
    judged = gr.jumps.flag(gr.timeseries.returns(gr.timeseries.resample(bars, "5m"), kind="log"))
    return judged.filter(pl.col("close_ts") <= through)


def _week_start(at: datetime) -> datetime:
    day = datetime(at.year, at.month, at.day, tzinfo=UTC)
    return day - timedelta(days=day.weekday())


def _day_start(at: datetime) -> datetime:
    return datetime(at.year, at.month, at.day, tzinfo=UTC)


def offsets_base(state: Path, code: str) -> dict[str, gr.models.hazard.Fit]:
    """The BTC and ETH mean through 2026-11-30, whose release, FOMC and venue β the xyz perps hold: kept once per galata-research commit."""
    want = {"code": code, "through": gr.models.hazard.OFFSETS_THROUGH}
    out = {m: _stored(state / f"crypto-offsets-{m}.json", want) for m in ("K", "E")}
    if all(out.values()):
        return out
    through = datetime.fromisoformat(gr.models.hazard.OFFSETS_THROUGH.replace("Z", "+00:00"))
    base = gr.models.hazard.crypto_base(through, history=history)
    for m in ("K", "E"):
        _keep(state / f"crypto-offsets-{m}.json", want, base[m])
    return {m: base[m] for m in ("K", "E")}


def xyz_fits(ticker: str, declared: Declared, state: Path, week: datetime, code: str) -> dict[str, gr.models.hazard.Fit]:
    """An xyz perp's K (and E when `p_jump` is declared), fitted on the tape through `week`'s Monday 00:00 UTC: stored, or refitted and stored.

    Refitted once a week, on every judged bar before the week, with the crypto pair's β as offsets
    (`shape="ny_oracle"`, the ticker's registered oracle schedule). A refusal (under four weeks of
    judged bars) raises for the caller to write absent rows; no older fit is used in its place.
    """
    wanted = ["K", "E"] if "p_jump" in declared.measures(ticker) else ["K"]
    want = {"code": code, "digest": declared.digest, "through": week.isoformat()}
    out, judged, base = {}, None, None
    for model in wanted:
        path = state / f"{ticker}-{model}.json"
        if (f := _stored(path, want)) is not None:
            out[model] = f
            continue
        if judged is None:
            judged, base = tape_history(ticker, week), offsets_base(state, code)
        table = gr.jumps.events(judged["ts"].min(), week, xyz=ticker, sourced=model == "E")
        f = gr.models.hazard.fit(judged, table, model=model, shape="ny_oracle", offsets=gr.models.hazard.crypto_offsets(base[model]), through=week)
        _keep(path, want, f)
        out[model] = f
    return out


def transfer_fits(ticker: str, declared: Declared, state: Path, day: datetime, crypto: dict, code: str) -> dict[str, gr.models.hazard.Fit]:
    """HYPE's K (and E): the BTC and ETH mean of this month's fits, α alone refitted on the 30 judged days of tape before `day`.

    `crypto` is `{"BTC": fits, "ETH": fits}` as `fits` made them this run. α is refitted once a UTC day
    and kept; the rest follows BTC's and ETH's monthly refit. Refused with under 30 days of judged tape.
    """
    wanted = ["K", "E"] if "p_jump" in declared.measures(ticker) else ["K"]
    out, trailing = {}, None
    since = day - timedelta(days=gr.models.hazard.TRANSFER_DAYS)
    for model in wanted:
        base = gr.models.hazard.crypto_mean([crypto["BTC"][model], crypto["ETH"][model]])
        want = {"code": code, "digest": declared.digest, "through": day.isoformat(), "base_through": base.fit_through}
        path = state / f"{ticker}-{model}.json"
        if (f := _stored(path, want)) is not None:
            out[model] = f
            continue
        if trailing is None:
            judged = tape_history(ticker, day)
            first = judged["ts"].min()
            if judged.height == 0 or first > since:
                held = 0.0 if judged.height == 0 else (day - first).total_seconds() / 86_400
                raise Refused(f"{held:.1f} days of judged tape for {ticker} before {day:%Y-%m-%d}; α needs {gr.models.hazard.TRANSFER_DAYS}")
            trailing = judged.filter(pl.col("ts") >= since)
        table = gr.jumps.events(since, day, sourced=model == "E")
        f = gr.models.hazard.refit_intercept(base, trailing, table)
        _keep(path, want, f)
        out[model] = f
    return out


def _fetched(asof: datetime) -> dict[str, str | None]:
    """Each event source's newest fetch, as a date, from its age at the asof; None for one never fetched."""
    ages = gr.jumps.calendar_age(asof)
    return {k: None if math.isinf(v) else (asof - timedelta(days=v)).date().isoformat() for k, v in ages.items()}


def _iso_micros(text: str) -> int:
    return micros(datetime.fromisoformat(text))


def _tables(declared: Declared, asof_ts: datetime, xyz: bool | str):
    """The event table over the forecast's hours, sourced when declared and fresh: `(table, full_absent, fetched)`."""
    ahead = asof_ts + timedelta(hours=declared.hours + 1)
    table = gr.jumps.events(asof_ts, ahead, sourced=False, xyz=xyz)
    if not declared.sourced:
        return table, None, None
    try:
        return gr.jumps.events(asof_ts, ahead, asof=asof_ts, calendar_days=declared.calendar_days, xyz=xyz), None, _fetched(asof_ts)
    except Refused as why:
        return table, str(why), None


def compute(declared: Declared, tape: Path, run: Run) -> Run:
    frame = fivemin()
    if frame.height == 0:
        run.said.append("jump_risk: no 5m bars")
        return run
    everyone = list(declared.instruments) + list(declared.xyz) + list(declared.transfer)
    held = frame.filter(pl.col("ticker").is_in(everyone))
    if held.height == 0:
        run.said.append(f"jump_risk: no 5m bars for {', '.join(everyone)}")
        return run
    asof_ts = held["close_ts"].max()
    asof = micros(asof_ts)
    stored = stored_asof(tape, SIGNAL).get(HORIZON)
    if stored is not None and asof <= stored:
        run.said.append(f"jump_risk: nothing new since {asof_ts:%Y-%m-%d %H:%M}")
        return run
    crypto_table = _tables(declared, asof_ts, False)
    state = tape.parent / "signals-state" / SIGNAL
    state.mkdir(parents=True, exist_ok=True)
    month, week, day = _month_start(asof_ts), _week_start(asof_ts), _day_start(asof_ts)
    crypto: dict[str, dict] = {}
    written = 0
    for ticker in everyone:
        measures = declared.measures(ticker)
        table, full_absent, fetched = crypto_table if ticker not in declared.xyz else _tables(declared, asof_ts, ticker)
        try:
            if ticker in declared.xyz:
                got = xyz_fits(ticker, declared, state, week, run.code)
            elif ticker in declared.transfer:
                for pair in ("BTC", "ETH"):
                    if pair not in crypto:
                        raise Refused(f"{pair}'s fit is absent this run, so the mean {ticker} takes cannot be made")
                got = transfer_fits(ticker, declared, state, day, crypto, run.code)
            else:
                got = fits(ticker, declared, state, month, run.code)
                crypto[ticker] = got
            k, e = got["K"], got.get("E")
            ahead_rows = gr.models.hazard.forecast(
                k, None, table, asof_ts, hours=declared.hours, sizes=False,
                full=e if "p_jump" in measures and full_absent is None else None,
                full_absent=full_absent if "p_jump" in measures else "not declared",
            )  # fmt: skip
        except Refused as why:
            run.rows.extend(_absent(ticker, asof, declared, str(why), run))
            run.said.append(f"jump_risk: {ticker} absent, {why}")
            continue
        if ticker in declared.xyz:
            rule = {"rule": "xyz", "schedule": k.schedule}
        elif ticker in declared.transfer:
            rule = {"rule": "transfer", "base": k.ticker, "alpha_through": day.isoformat()}
        else:
            rule = {}
        run.rows.extend(_rows(ticker, asof, declared, k, e, ahead_rows, fetched, run, rule))
        written += 1
    run.said.append(f"jump_risk: {written} of {len(everyone)} instruments at {asof_ts:%Y-%m-%d %H:%M}, {declared.hours} hours")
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
        for m in declared.measures(ticker)
    ]


def _rows(ticker, asof, declared, k, e, ahead: pl.DataFrame, fetched, run, rule: dict | None = None) -> list[dict]:
    """A row per hour and declared measure; `rule` names an added ticker's rule (and HYPE's α-through) in `params`."""
    rows = []
    measures = declared.measures(ticker)
    rule = rule or {}
    for r in ahead.iter_rows(named=True):
        base = {"events": r["kinds"], "registration": REGISTRATION, **rule}
        if "p_jump_clock" in measures:
            rows.append(_row(ticker, asof, r["h"], "p_jump_clock", run, value=r["p_jump_clock"], absent=None, params={**base, "model": "K"}, fit=k))
        if "p_jump" in measures:
            ok = r["p_jump"] is not None
            rows.append(_row(
                ticker, asof, r["h"], "p_jump", run, value=r["p_jump"] if ok else None, absent=None if ok else r["absent"],
                params={**base, "model": "E", **({"calendar_fetched": fetched} if ok else {})}, fit=e if ok else None,
            ))  # fmt: skip
    return rows
