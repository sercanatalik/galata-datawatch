"""`macro`: each asset class's state, every three hours (`add-macro-signal`).

Per declared class (`[macro.3h]`: crypto, equities, commodities, bonds, usd),
at each three-hour close in UTC:

- `r3` and `r24`, the class's change over the last 3 and 24 hours: the
  weighted sum of its markets' **log changes in the oracle price**, a market
  declared `invert` negated. A quote in dollars per unit is inverted so `usd`
  reads as the dollar's strength. A log change makes that exact, and weights
  add;
- a market declared `change = "difference"` counts by how far its oracle
  moved, not by what share, and any market's change is multiplied by its
  `scale`. `bonds` is so declared **in basis points of yield**, yields up
  being +1: a yield in percent differenced and scaled by 100, a bond price's
  log change inverted and scaled by what its duration makes of it;
- `score = w24 × r24 / θ24 + w3 × r3 / θ3`. Each change is divided by its own
  threshold first: a 3-hour move is about √(3/24) the size of a 24-hour one,
  so blended raw it would not register;
- `state`: −1 at a score of −1 or below, +1 at +1 or above, else 0.

**The oracle, always.** Never a trade bar, a mid or a mark: `para:30Y` trades
a few times a day and the thin xyz markets leave half their half hours
without a trade, while the oracle prints about once a second. The price at a
time is the last print received in the `stale_minutes` before it.

**Absent, never stale.** A class is not computed from the markets it happens
to have: one without a price at the asof or at a window's start makes every
measure that needs it absent, naming the market and the time. A market newly
captured so gives its class no `r24` for its first day.

**Nothing fitted.** Every figure can be recomputed from its own row: `params`
carries each market's weight, inversion and own changes, and the thresholds.
"""

from __future__ import annotations

import json
import math
import time
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

import polars as pl

from .frontier import frontier, period
from .varcov import Run, stored_asof

SIGNAL = "macro"
HORIZON = "3h"
HOUR_US = 3_600_000_000
PERIOD_US = 3 * HOUR_US
#: Each change's window, by its measure.
WINDOWS = {"r3": 3 * HOUR_US, "r24": 24 * HOUR_US}
#: A mark's partition is its venue time's date, a moment before its receipt.
PARTITION_SLACK_US = 60_000_000
#: How a market's change is taken from its two oracle prices.
CHANGES = {"log": lambda now, then: math.log(now / then), "difference": lambda now, then: now - then}


@dataclass(frozen=True)
class Market:
    """One perp standing for part of a class: the tape's bare ticker, and how its change counts."""

    ticker: str
    dex: str
    invert: bool
    weight: float
    #: "log": ln(now / then). "difference": now − then, for a yield in percent.
    change: str = "log"
    #: What the change is multiplied by, to put a class's markets in one unit.
    scale: float = 1.0


@dataclass(frozen=True)
class Class:
    name: str
    #: θ24: the 24-hour change at which the class alone would leave neutral.
    threshold: float
    markets: tuple[Market, ...]


@dataclass(frozen=True)
class Declared:
    """`[macro.3h]` in signals.toml."""

    classes: tuple[Class, ...]
    #: The blend's weights on the scaled changes, by measure.
    blend: dict
    #: θ3 = this × θ24.
    ratio: float
    stale_us: int

    @classmethod
    def declared(cls, table: dict) -> "Declared":
        blend = table.get("blend", {})
        if set(blend) != set(WINDOWS) or not all(_positive(blend[m]) for m in WINDOWS):
            raise ValueError("macro.3h.blend must give r24 and r3, both positive")
        if abs(sum(blend.values()) - 1) > 1e-9:
            raise ValueError("macro.3h.blend must sum to one: the state leaves neutral at a score of one")
        ratio, stale = table.get("threshold_3h_ratio"), table.get("stale_minutes")
        if not _positive(ratio):
            raise ValueError("macro.3h.threshold_3h_ratio must be positive")
        if not _positive(stale):
            raise ValueError("macro.3h.stale_minutes must be positive")
        classes = tuple(_class(name, body) for name, body in table.get("classes", {}).items())
        if not classes:
            raise ValueError("macro.3h declares no class")
        return cls(classes=classes, blend={m: float(blend[m]) for m in WINDOWS}, ratio=float(ratio), stale_us=int(stale * 60_000_000))

    @property
    def tickers(self) -> list[str]:
        return sorted({m.ticker for c in self.classes for m in c.markets})


def _positive(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value > 0


def _class(name: str, body: dict) -> Class:
    if not _positive(body.get("threshold")):
        raise ValueError(f"macro class {name}: threshold must be positive")
    declared = body.get("markets", [])
    if not declared:
        raise ValueError(f"macro class {name}: no market")
    tickers = [m.get("ticker") for m in declared]
    if not all(isinstance(t, str) and t for t in tickers):
        raise ValueError(f"macro class {name}: every market needs a ticker")
    twice = sorted({t for t in tickers if tickers.count(t) > 1})
    if twice:
        raise ValueError(f"macro class {name}: {', '.join(twice)} named twice")
    weighted = [m for m in declared if "weight" in m]
    if weighted and len(weighted) != len(declared):
        raise ValueError(f"macro class {name}: a weight for every market or for none")
    if not all(_positive(m["weight"]) for m in weighted):
        raise ValueError(f"macro class {name}: weights must be positive")
    if not all(m.get("change", "log") in CHANGES for m in declared):
        raise ValueError(f"macro class {name}: a market's change is one of {', '.join(CHANGES)}")
    if not all(_positive(m.get("scale", 1.0)) for m in declared):
        raise ValueError(f"macro class {name}: scales must be positive")
    total = sum(m["weight"] for m in weighted) if weighted else float(len(declared))
    markets = tuple(
        Market(ticker=m["ticker"], dex=m.get("dex", "main"), invert=bool(m.get("invert", False)), weight=(m["weight"] if weighted else 1.0) / total, change=m.get("change", "log"), scale=float(m.get("scale", 1.0)))  # fmt: skip
        for m in declared
    )
    return Class(name=name, threshold=float(body["threshold"]), markets=markets)


# The record, behind a name a test can replace.
def oracles(tape: Path, tickers: list[str], at: int, stale_us: int) -> dict[str, float]:
    """Each ticker's last positive oracle print received in [at − stale, at]; a ticker with none is not in it."""
    root = tape / "kind=marks"
    lo = at - stale_us
    first, last = _day(lo - PARTITION_SLACK_US), _day(at)
    files = [
        str(f)
        for d in (root.glob("date=*") if root.is_dir() else ())
        if d.is_dir() and first <= d.name.removeprefix("date=") <= last
        for f in d.glob("*.parquet")
        if not f.name.startswith(".")
    ]
    if not files:
        return {}
    frame = (
        pl.scan_parquet(sorted(files), hive_partitioning=False)
        .filter((pl.col("recv_micros") >= lo) & (pl.col("recv_micros") <= at) & pl.col("ticker").is_in(tickers))
        .select("ticker", "recv_micros", pl.col("oracle").cast(pl.Float64))
        .filter(pl.col("oracle") > 0)
        .group_by("ticker")
        .agg(pl.col("oracle").sort_by("recv_micros").last())
        .collect()
    )
    return dict(zip(frame["ticker"].to_list(), frame["oracle"].to_list()))


def _day(us: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(us // 1_000_000))


def _at(us: int) -> str:
    return f"{datetime.fromtimestamp(us / 1_000_000, tz=UTC):%Y-%m-%d %H:%M}"


def compute(declared: Declared, tape: Path, run: Run) -> Run:
    """The latest three-hour close the tape holds whole, if no state for it is stored yet."""
    # The last whole period on the tape as well as by the clock (frontier.py).
    asof = period(run, PERIOD_US, frontier(tape, ("marks",)))
    stored = stored_asof(tape, SIGNAL).get(HORIZON)
    if not run.redo and stored is not None and asof <= stored:
        run.said.append(f"macro: nothing new since {_at(stored)}")
        return run
    tickers = declared.tickers
    now = oracles(tape, tickers, asof, declared.stale_us)
    then = {measure: oracles(tape, tickers, asof - width, declared.stale_us) for measure, width in WINDOWS.items()}
    states = []
    for c in declared.classes:
        rows = _rows(declared, c, asof, now, then, run)
        run.rows.extend(rows)
        state = next(r for r in rows if r["measure"] == "state")
        states.append(f"{c.name} {state['value']:+.0f}" if state["value"] is not None else f"{c.name} absent")
    run.said.append(f"macro: {', '.join(states)} at {_at(asof)}")
    return run


def _rows(declared: Declared, c: Class, asof: int, now: dict, then: dict, run: Run) -> list[dict]:
    """One class's four measures at `asof`."""
    # Each market's own change per window, where it has a price at both ends.
    own = {
        measure: {
            m.ticker: (-1 if m.invert else 1) * m.scale * CHANGES[m.change](now[m.ticker], then[measure][m.ticker])
            for m in c.markets
            if m.ticker in now and m.ticker in then[measure]
        }
        for measure in WINDOWS
    }
    thresholds = {"r24": c.threshold, "r3": c.threshold * declared.ratio}
    params = {
        "price": "oracle",
        "blend": declared.blend,
        "threshold_24h": thresholds["r24"],
        "threshold_3h": thresholds["r3"],
        "stale_minutes": declared.stale_us / 60_000_000,
        "markets": [
            {"ticker": m.ticker, "dex": m.dex, "weight": m.weight, "invert": m.invert, "change": m.change, "scale": m.scale, "r3": own["r3"].get(m.ticker), "r24": own["r24"].get(m.ticker)}
            for m in c.markets
        ],
    }
    base = {
        "signal": SIGNAL, "horizon": HORIZON, "ticker_i": c.name, "ticker_j": None, "h": 1, "asof_micros": asof,
        "target_micros": asof, "computed_micros": run.computed_micros, "fitted_through_micros": None, "fit_from_micros": None,
        "model": "oracle-blend", "params": json.dumps(params, sort_keys=True),
        "fitted": False, "after_gap": False, "code": run.code, "run_id": run.run_id,
    }  # fmt: skip
    rows = []

    def put(measure: str, value: float | None, reason: str | None):
        rows.append({**base, "measure": measure, "value": value, "absent": None if value is not None else reason, "n_eff": float(len(c.markets))})

    # What each market lacks, per window: the times it has no price for.
    lacking = {
        measure: {m.ticker: [t for t, held in ((asof, now), (asof - width, then[measure])) if m.ticker not in held] for m in c.markets}
        for measure, width in WINDOWS.items()
    }
    changes = {}
    for measure in WINDOWS:
        if any(lacking[measure].values()):
            put(measure, None, _reason(declared, [lacking[measure]]))
        else:
            changes[measure] = sum(m.weight * own[measure][m.ticker] for m in c.markets)
            put(measure, changes[measure], None)
    if len(changes) < len(WINDOWS):
        why = _reason(declared, list(lacking.values()))
        put("score", None, why)
        put("state", None, why)
        return rows
    score = sum(declared.blend[measure] * changes[measure] / thresholds[measure] for measure in WINDOWS)
    put("score", score, None)
    put("state", -1.0 if score <= -1 else 1.0 if score >= 1 else 0.0, None)
    return rows


def _reason(declared: Declared, lacking: list[dict]) -> str:
    """Each market without a price and the times it has none for, in the class's order."""
    times: dict[str, list[int]] = {}
    for per_market in lacking:
        for ticker, missing in per_market.items():
            if missing:
                times.setdefault(ticker, [])
                times[ticker].extend(t for t in missing if t not in times[ticker])
    named = "; ".join(f"{ticker} at {', '.join(_at(t) for t in sorted(ts, reverse=True))}" for ticker, ts in times.items())
    return f"no oracle price in the {declared.stale_us // 60_000_000} minutes before: {named}"
