"""The macro states on oracle prices made in the test."""

from __future__ import annotations

import json
import math
import tomllib
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from galata_signals import macro, schema, varcov

ASOF = datetime(2026, 12, 3, 9, 0, tzinfo=UTC)
SEC = 1_000_000
MIN = 60 * SEC
HOUR = 3600 * SEC
A = varcov.micros(ASOF)
T3, T24 = A - 3 * HOUR, A - 24 * HOUR


def _table(**classes):
    return {"blend": {"r24": 0.7, "r3": 0.3}, "threshold_3h_ratio": 0.35, "stale_minutes": 15, "classes": classes}


TABLE = _table(
    crypto={"threshold": 0.01, "markets": [{"ticker": "BTC"}, {"ticker": "ETH"}]},
    bonds={
        "threshold": 4.0,
        "markets": [
            {"ticker": "10Y", "dex": "para", "change": "difference", "scale": 100},
            {"ticker": "30Y", "dex": "para", "change": "difference", "scale": 100},
            {"ticker": "TLT", "dex": "xyz", "invert": True, "scale": 606},
        ],
    },
    usd={
        "threshold": 0.005,
        "markets": [
            {"ticker": "EUR", "dex": "xyz", "invert": True, "weight": 57.6},
            {"ticker": "JPY", "dex": "xyz", "weight": 13.6},
            {"ticker": "GBP", "dex": "xyz", "invert": True, "weight": 11.9},
        ],
    },
)
DECLARED = macro.Declared.declared(TABLE)
FLAT = {t: 100.0 for t in DECLARED.tickers}


def _moved(**pct):
    """The prices now, each named ticker having moved by that log change in percent from 100."""
    return {**FLAT, **{t.removeprefix("_"): 100.0 * math.exp(p / 100) for t, p in pct.items()}}


@pytest.fixture(name="record")
def _record(monkeypatch):
    held = {A: dict(FLAT), T3: dict(FLAT), T24: dict(FLAT)}
    monkeypatch.setattr(macro, "oracles", lambda tape, tickers, at, stale_us: {t: p for t, p in held[at].items() if t in tickers})
    return held


def _got(tmp_path, name, declared=DECLARED):
    run = varcov.Run(computed_micros=A + 45 * MIN, code="abc", signal="macro")
    return {r["measure"]: r for r in macro.compute(declared, tmp_path, run).rows if r["ticker_i"] == name}


def _one(threshold=0.01):
    return macro.Declared.declared(_table(one={"threshold": threshold, "markets": [{"ticker": "BTC"}]}))


# The declaration.


def the_dollars_weights_are_normalised():
    usd = next(c for c in DECLARED.classes if c.name == "usd")
    assert [round(m.weight, 3) for m in usd.markets] == [0.693, 0.164, 0.143]
    assert [m.invert for m in usd.markets] == [True, False, True]


def no_weight_given_is_an_equal_share():
    crypto = next(c for c in DECLARED.classes if c.name == "crypto")
    assert [(m.ticker, m.weight, m.invert, m.dex) for m in crypto.markets] == [("BTC", 0.5, False, "main"), ("ETH", 0.5, False, "main")]


@pytest.mark.parametrize(
    ("body", "said"),
    [
        ({"threshold": 0.01, "markets": []}, "no market"),
        ({"threshold": 0.01, "markets": [{"ticker": "BTC"}, {"ticker": "BTC"}]}, "BTC named twice"),
        ({"threshold": 0.01, "markets": [{"ticker": "BTC", "weight": 1}, {"ticker": "ETH"}]}, "a weight for every market or for none"),
        ({"threshold": 0.01, "markets": [{"ticker": "BTC", "weight": 0}, {"ticker": "ETH", "weight": 1}]}, "weights must be positive"),
        ({"threshold": 0, "markets": [{"ticker": "BTC"}]}, "threshold must be positive"),
        ({"markets": [{"ticker": "BTC"}]}, "threshold must be positive"),
    ],
)
def a_class_that_cannot_be_computed_is_refused_by_name(body, said):
    with pytest.raises(ValueError, match=f"macro class odd: {said}"):
        macro.Declared.declared(_table(odd=body))


def a_declaration_with_no_class_or_a_blend_not_summing_to_one_is_refused():
    with pytest.raises(ValueError, match="declares no class"):
        macro.Declared.declared(_table())
    with pytest.raises(ValueError, match="must sum to one"):
        macro.Declared.declared({**TABLE, "blend": {"r24": 0.7, "r3": 0.2}})
    with pytest.raises(ValueError, match="r24 and r3"):
        macro.Declared.declared({**TABLE, "blend": {"r24": 1.0}})


def the_committed_declaration_loads():
    with (Path(__file__).resolve().parents[1] / "signals.toml").open("rb") as fh:
        declared = macro.Declared.declared(tomllib.load(fh)["macro"]["3h"])
    classes = {c.name: c for c in declared.classes}
    assert list(classes) == ["crypto", "equities", "commodities", "bonds", "usd"]
    assert {n: c.threshold for n, c in classes.items()} == {"crypto": 0.01, "equities": 0.01, "commodities": 0.01, "bonds": 2.8, "usd": 0.005}
    assert {n: [m.ticker for m in c.markets] for n, c in classes.items()} == {
        "crypto": ["BTC", "ETH"],
        "equities": ["SP500", "XYZ100"],
        "commodities": ["CL", "GOLD"],
        "bonds": ["10Y", "30Y", "TLT"],
        "usd": ["EUR", "JPY", "GBP"],
    }
    assert [m.ticker for c in declared.classes for m in c.markets if m.invert] == ["TLT", "EUR", "GBP"]
    assert [round(m.weight, 3) for m in classes["usd"].markets] == [0.693, 0.164, 0.143]
    assert (declared.blend, declared.ratio, declared.stale_us) == ({"r3": 0.3, "r24": 0.7}, 0.35, 15 * MIN)


# The oracle at a time, read from marks written to a tape.


def _marks(tape, rows):
    """(ticker, micros received, oracle or None) per mark, in the tape's own types."""
    table = pa.table(
        {
            "venue": ["hyperliquid"] * len(rows),
            "ticker": [t for t, _, _ in rows],
            "recv_micros": pa.array([r for _, r, _ in rows], pa.int64()),
            "oracle": pa.array([None if o is None else Decimal(o) for _, _, o in rows], pa.decimal128(38, 18)),
        }
    )
    for day in sorted({macro._day(r) for _, r, _ in rows}):
        d = tape / "kind=marks" / f"date={day}"
        d.mkdir(parents=True, exist_ok=True)
        pq.write_table(table.filter(pa.array([macro._day(r) == day for _, r, _ in rows])), d / "s.parquet")


def the_oracle_at_a_time_is_the_last_print_within_the_staleness(tmp_path):
    _marks(
        tmp_path,
        [
            ("BTC", A - 20 * MIN, "90"),  # older than the staleness
            ("BTC", A - 10 * MIN, "100"),
            ("BTC", A - 1 * SEC, "101.5"),  # the last at or before
            ("BTC", A + 1 * SEC, "110"),  # after the time
            ("ETH", A - 16 * MIN, "50"),  # only a stale one
            ("GOLD", A - 5 * MIN, "4000"),  # not asked for
            ("TLT", A - 5 * MIN, "80"),
            ("TLT", A - 1 * MIN, None),  # an option-style mark with no oracle
            ("TLT", A - 30 * SEC, "0"),  # not a price
        ],
    )
    assert macro.oracles(tmp_path, ["BTC", "ETH", "TLT"], A, 15 * MIN) == {"BTC": 101.5, "TLT": 80.0}


def a_print_exactly_at_the_time_or_at_the_staleness_counts(tmp_path):
    _marks(tmp_path, [("BTC", A, "100"), ("ETH", A - 15 * MIN, "50")])
    assert macro.oracles(tmp_path, ["BTC", "ETH"], A, 15 * MIN) == {"BTC": 100.0, "ETH": 50.0}


def a_time_at_midnight_reads_the_day_before(tmp_path):
    midnight = varcov.micros(datetime(2026, 12, 3, 0, 0, tzinfo=UTC))
    _marks(tmp_path, [("BTC", midnight - 2 * SEC, "100"), ("BTC", midnight + 2 * SEC, "105")])
    assert macro.oracles(tmp_path, ["BTC"], midnight, 15 * MIN) == {"BTC": 100.0}
    assert macro.oracles(tmp_path / "nowhere", ["BTC"], midnight, 15 * MIN) == {}


# The changes.


def a_yield_that_rose_is_a_rise(record, tmp_path):
    record[T3] = {**FLAT, "10Y": 5.000, "30Y": 5.000}
    record[A] = {**FLAT, "10Y": 5.050, "30Y": 5.000}
    got = _got(tmp_path, "bonds")
    # 5 bp on one of three equal markets, whatever the yield's level.
    assert got["r3"]["value"] == pytest.approx(5.0 / 3)
    own = {m["ticker"]: m for m in json.loads(got["r3"]["params"])["markets"]}
    assert own["10Y"]["r3"] == pytest.approx(5.0) and own["TLT"]["r3"] == 0.0
    assert (own["10Y"]["change"], own["10Y"]["scale"], own["TLT"]["change"], own["TLT"]["scale"]) == ("difference", 100.0, "log", 606.0)


def a_class_is_the_weighted_change_of_its_markets(record, tmp_path):
    record[A] = _moved(BTC=-2.0, ETH=-1.0)
    got = _got(tmp_path, "crypto")
    assert got["r24"]["value"] == pytest.approx(-0.015)
    assert got["r3"]["value"] == pytest.approx(-0.015)
    assert got["r24"]["n_eff"] == 2 and got["r24"]["horizon"] == "3h" and got["r24"]["model"] == "oracle-blend"


# The blend: r24 and r3 in percent, at a threshold of 1%.
@pytest.mark.parametrize(
    ("r24", "r3", "score", "state"),
    [
        (-1.6, 0.0, -1.12, -1.0),  # a slow fall through the day
        (-0.6, -0.5, -0.849, 0.0),  # a fresh sharp drop, not enough
        (-0.6, -1.5, -1.706, -1.0),  # one large enough
        (-1.2, 0.4, -0.497, 0.0),  # a down day that is bouncing
        (1.6, 0.0, 1.12, 1.0),
        (0.2, 0.1, 0.226, 0.0),
    ],
)
def the_state_weighs_the_day_more(record, tmp_path, r24, r3, score, state):
    # BTC at 100 now: where it stood three and 24 hours ago gives the changes.
    record[T24] = {"BTC": 100.0 * math.exp(-r24 / 100)}
    record[T3] = {"BTC": 100.0 * math.exp(-r3 / 100)}
    got = _got(tmp_path, "one", _one())
    assert got["r24"]["value"] == pytest.approx(r24 / 100) and got["r3"]["value"] == pytest.approx(r3 / 100)
    assert got["score"]["value"] == pytest.approx(score, abs=1e-3)
    assert got["state"]["value"] == state


@pytest.mark.parametrize(("bp", "state"), [(6.0, 1.0), (-6.0, -1.0), (-4.0, 0.0), (3.0, 0.0)])
def the_bonds_are_in_basis_points_of_yield(record, tmp_path, bp, state):
    # Both yields by `bp` over the day and TLT by what its scale makes the same, with no 3-hour change.
    record[A] = {**FLAT, "10Y": 100.0 + bp / 100, "30Y": 100.0 + bp / 100, "TLT": 100.0 * math.exp(-bp / 606)}
    record[T3] = dict(record[A])
    got = _got(tmp_path, "bonds")
    assert got["r24"]["value"] == pytest.approx(bp) and got["r3"]["value"] == pytest.approx(0.0)
    # The day alone leaves neutral at 4 / 0.7, about 5.7 bp.
    assert got["score"]["value"] == pytest.approx(0.7 * bp / 4) and got["state"]["value"] == state


@pytest.mark.parametrize(("market", "said"), [({"change": "ratio"}, "a market's change is one of log, difference"), ({"scale": 0}, "scales must be positive")])
def a_change_or_scale_that_cannot_be_computed_is_refused(market, said):
    with pytest.raises(ValueError, match=f"macro class one: {said}"):
        macro.Declared.declared(_table(one={"threshold": 0.01, "markets": [{"ticker": "BTC", **market}]}))


def a_falling_euro_is_a_stronger_dollar(record, tmp_path):
    record[A] = {**FLAT, "EUR": 100.0 * 0.985}
    record[T3] = dict(record[A])
    got = _got(tmp_path, "usd")
    assert got["r24"]["value"] == pytest.approx(0.01047, abs=1e-5)
    assert got["score"]["value"] == pytest.approx(1.466, abs=1e-3) and got["state"]["value"] == 1.0


# Absence.


def a_market_first_captured_two_hours_ago_costs_its_class_only(record, tmp_path):
    del record[T3]["30Y"], record[T24]["30Y"]
    got = _got(tmp_path, "bonds")
    assert all(got[m]["value"] is None for m in ("r3", "r24", "score", "state"))
    assert got["r3"]["absent"] == "no oracle price in the 15 minutes before: 30Y at 2026-12-03 06:00"
    assert got["r24"]["absent"] == "no oracle price in the 15 minutes before: 30Y at 2026-12-02 09:00"
    assert got["state"]["absent"] == got["score"]["absent"] == "no oracle price in the 15 minutes before: 30Y at 2026-12-03 06:00, 2026-12-02 09:00"
    own = {m["ticker"]: m for m in json.loads(got["state"]["params"])["markets"]}
    assert own["30Y"]["r3"] is None and own["10Y"]["r3"] == 0.0
    assert all(_got(tmp_path, "crypto")[m]["value"] is not None for m in ("r3", "r24", "score", "state"))


def an_outage_a_day_ago_leaves_the_three_hour_change(record, tmp_path):
    record[T24] = {}
    for name in ("crypto", "bonds", "usd"):
        got = _got(tmp_path, name)
        assert got["r3"]["value"] == 0.0
        assert got["r24"]["value"] is None and got["score"]["value"] is None and got["state"]["value"] is None
    assert _got(tmp_path, "crypto")["state"]["absent"] == "no oracle price in the 15 minutes before: BTC at 2026-12-02 09:00; ETH at 2026-12-02 09:00"


def a_market_with_no_price_now_is_named_once(record, tmp_path):
    del record[A]["ETH"]
    got = _got(tmp_path, "crypto")
    assert got["r3"]["absent"] == got["state"]["absent"] == "no oracle price in the 15 minutes before: ETH at 2026-12-03 09:00"


# What a row states.


def a_state_can_be_recomputed_from_its_own_row(record, tmp_path):
    record[A] = {**FLAT, "EUR": 98.0, "JPY": 101.0, "GBP": 99.5}
    record[T3] = {**FLAT, "EUR": 99.0}
    got = _got(tmp_path, "usd")
    p = json.loads(got["state"]["params"])
    assert (p["price"], p["stale_minutes"]) == ("oracle", 15)
    assert [(m["ticker"], m["dex"], m["invert"]) for m in p["markets"]] == [("EUR", "xyz", True), ("JPY", "xyz", False), ("GBP", "xyz", True)]
    r = {w: sum(m["weight"] * m[w] for m in p["markets"]) for w in ("r3", "r24")}
    score = p["blend"]["r24"] * r["r24"] / p["threshold_24h"] + p["blend"]["r3"] * r["r3"] / p["threshold_3h"]
    assert (p["threshold_24h"], p["threshold_3h"]) == (0.005, pytest.approx(0.00175))
    assert got["r3"]["value"] == pytest.approx(r["r3"]) and got["r24"]["value"] == pytest.approx(r["r24"])
    assert got["score"]["value"] == pytest.approx(score)
    assert got["state"]["value"] == (1.0 if score >= 1 else -1.0 if score <= -1 else 0.0) == 1.0


# Once per period.


def _run(tape, at):
    return macro.compute(DECLARED, tape, varcov.Run(computed_micros=at, code="abc", signal="macro"))


def _store(tape, rows):
    d = tape / "kind=signals" / f"date={macro._day(rows[0]['asof_micros'])}"
    d.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema.SCHEMA), d / f"{rows[0]['run_id']}.parquet")


def the_period_is_written_once_the_tape_holds_it_whole(record, tmp_path):
    record[A - 3 * HOUR] = dict(FLAT)
    record[A - 6 * HOUR] = dict(FLAT)
    record[A - 27 * HOUR] = dict(FLAT)
    # At 09:15 the tape ends at 08:40: the period to 09:00 is not on it, the one to 06:00 is.
    _marks(tmp_path, [("BTC", A - 20 * MIN, "100")])
    early = _run(tmp_path, A + 15 * MIN)
    assert {r["asof_micros"] for r in early.rows} == {A - 3 * HOUR}
    _store(tmp_path, early.rows)
    # At 09:45 it reaches 09:40.
    _marks(tmp_path, [("BTC", A + 40 * MIN, "100")])
    run = _run(tmp_path, A + 45 * MIN)
    assert {r["asof_micros"] for r in run.rows} == {A} and {r["target_micros"] for r in run.rows} == {A}
    assert sorted((r["ticker_i"], r["measure"]) for r in run.rows) == sorted((c, m) for c in ("crypto", "bonds", "usd") for m in ("r3", "r24", "score", "state"))
    assert run.said == ["macro: crypto +0, bonds +0, usd +0 at 2026-12-03 09:00"]
    assert run.run_id == f"macro-{A + 45 * MIN}" and {r["h"] for r in run.rows} == {1}
    schema.write(run.rows, tmp_path / "out" / "macro.arrow")
    _store(tmp_path, run.rows)
    # At 10:15 nothing is new.
    again = _run(tmp_path, A + 75 * MIN)
    assert again.rows == [] and again.said == ["macro: nothing new since 2026-12-03 09:00"]


def an_absent_class_is_said_and_still_written(record, tmp_path):
    del record[T24]["TLT"]
    run = _run(tmp_path, A + 45 * MIN)
    assert run.said == ["macro: crypto +0, bonds absent, usd +0 at 2026-12-03 09:00"]
    schema.write(run.rows, tmp_path / "macro.arrow")
