"""The signal flow: each signal by its one writer, in order; a Python calculator's commit only when it wrote."""

from __future__ import annotations

import pytest

from flows import _runner
from flows import signals
from flows.signals import derive_the_signals


TEN = ("carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "macro")


def writers(monkeypatch, rust: tuple[str, ...]) -> None:
    monkeypatch.setattr(signals, "RUST", rust)
    monkeypatch.setattr(signals, "PYTHON", tuple(s for s in signals.CALCULATORS if s not in rust))


@pytest.fixture
def one_in_python(monkeypatch):
    """The lists as they were before `realvol` moved: the Python steps are
    still what a reverted move runs, so they are still tested."""
    writers(monkeypatch, TEN)


def no_commit_follows_nothing_new(tools, config, one_in_python):
    tools.exits("galata-quant-signals", 3)
    tools.exits("galata-signals", 3)
    tools.exits("galata-signals-commit", 0)
    said = derive_the_signals(str(config))
    assert all(said[s].startswith("nothing to do") for s in signals.PYTHON)
    assert tools.calls("galata-signals-commit") == []


def a_written_file_is_committed(tools, config, one_in_python):
    tools.exits("galata-quant-signals", 0)
    tools.exits("galata-signals", 0)
    tools.exits("galata-signals-commit", 0)
    said = derive_the_signals(str(config))
    assert set(said) == {s + c for s in signals.PYTHON for c in ("", " commit")} | set(signals.RUST)
    calls = tools.calls("galata-signals")
    first = calls[0]
    commits = tools.calls("galata-signals-commit")
    assert [c["argv"][0] for c in calls] == list(signals.PYTHON)
    assert [c["argv"][0] for c in commits] == [str(signals.STAGING / f"{s}.arrow") for s in signals.PYTHON]
    assert first["argv"][first["argv"].index("--out") + 1] == str(signals.STAGING / f"{signals.PYTHON[0]}.arrow")
    assert first["argv"][-1] == str(signals.DECLARED)
    commit = commits[0]
    # A built environment, nothing inherited, for both.
    assert set(commit["env"]) <= {"GALATA_CONFIG", "PATH", "RUST_LOG", "NO_COLOR", "PWD", "SHLVL", "_"}


def a_refused_commit_fails_the_run(tools, config, one_in_python):
    tools.exits("galata-quant-signals", 0)
    tools.exits("galata-signals", 0)
    tools.exits("galata-signals-commit", 2)
    with pytest.raises(_runner.Broken, match="galata-signals-commit exited 2"):
        derive_the_signals(str(config))


def a_broken_calculator_does_not_cost_the_next(tools, config, monkeypatch):
    writers(monkeypatch, tuple(s for s in TEN if s not in ("carry", "jumps")))
    first, rest = signals.PYTHON[0], signals.PYTHON[1:]
    assert rest
    tools.exits("galata-signals", 1, 0)  # the first broken, the rest fine
    tools.exits("galata-signals-commit", 0)
    tools.exits("galata-quant-signals", 0)
    with pytest.raises(_runner.Broken, match=f"{first}: galata-signals exited 1"):
        derive_the_signals(str(config))
    assert [c["argv"][0] for c in tools.calls("galata-signals-commit")] == [str(signals.STAGING / f"{s}.arrow") for s in rest]


def the_covariance_is_not_derived_here(tools, config, one_in_python):
    tools.exits("galata-quant-signals", 3)
    tools.exits("galata-signals", 3)
    derive_the_signals(str(config))
    asked = [c["argv"][0] for c in tools.calls("galata-signals")]
    assert "varcov" not in asked and "backtest" not in asked and asked[-1] == signals.PYTHON[-1]


def a_missing_calculator_names_its_sync(tools, config, tmp_path, monkeypatch, one_in_python):
    monkeypatch.setattr(_runner, "SIGNALS", tmp_path / "nowhere")
    with pytest.raises(_runner.Broken, match="uv sync --project py/signals"):
        derive_the_signals(str(config))


def the_signal_flow_holds_the_record():
    assert derive_the_signals.options["resources"] == {"galata-record": 1}


def a_signal_that_changed_writer_is_computed_and_committed_by_one_tool(tools, config, monkeypatch):
    writers(monkeypatch, ("carry", "macro"))
    tools.exits("galata-signals", 0)
    tools.exits("galata-signals-commit", 0)
    tools.exits("galata-quant-signals", 0, 3)  # carry wrote, macro had nothing new
    said = derive_the_signals(str(config))
    rust = tools.calls("galata-quant-signals")
    assert [c["argv"][0] for c in rust] == ["carry", "macro"]
    assert rust[0]["argv"][1:] == ["--var", str(_runner.REPO / "var"), "--config", str(signals.DECLARED)]
    # No Python calculator, no hand-off and no commit step for either.
    asked = [c["argv"][0] for c in tools.calls("galata-signals")]
    assert "carry" not in asked and "macro" not in asked
    committed = [c["argv"][0] for c in tools.calls("galata-signals-commit")]
    assert str(signals.STAGING / "carry.arrow") not in committed and str(signals.STAGING / "macro.arrow") not in committed
    assert "carry commit" not in said and "macro commit" not in said
    # Its status is read as the covariance's is: 3 is nothing to do, not a failure.
    assert said["carry"].startswith("galata-quant-signals said its piece")
    assert said["macro"].startswith("nothing to do")


def the_order_of_a_run_does_not_follow_the_writer(tools, config, monkeypatch):
    writers(monkeypatch, ("liquidity", "macro"))
    for tool in ("galata-signals", "galata-signals-commit", "galata-quant-signals"):
        tools.exits(tool, 0)
    said = derive_the_signals(str(config))
    assert [s for s in said if not s.endswith(" commit")] == list(signals.CALCULATORS)
    assert [c["argv"][0] for c in tools.calls("galata-signals")] == [s for s in signals.CALCULATORS if s not in ("liquidity", "macro")]


def a_broken_rust_calculator_does_not_cost_the_next(tools, config, monkeypatch):
    writers(monkeypatch, ("carry",))
    tools.exits("galata-quant-signals", 1)
    tools.exits("galata-signals", 0)
    tools.exits("galata-signals-commit", 0)
    with pytest.raises(_runner.Broken, match="carry: galata-quant-signals exited 1"):
        derive_the_signals(str(config))
    assert [c["argv"][0] for c in tools.calls("galata-signals")][0] == "jumps"


def a_run_with_only_the_ten_moved_runs_python_for_realvol_alone(tools, config, monkeypatch):
    writers(monkeypatch, TEN)
    for tool in ("galata-signals", "galata-signals-commit", "galata-quant-signals"):
        tools.exits(tool, 0)
    derive_the_signals(str(config))
    assert [c["argv"][0] for c in tools.calls("galata-signals")] == ["realvol"]
    assert [c["argv"][0] for c in tools.calls("galata-quant-signals")] == [s for s in signals.CALCULATORS if s in TEN]
    assert "varcov" not in [c["argv"][0] for c in tools.calls("galata-quant-signals")]


def a_run_as_committed_runs_every_signal_in_order_and_no_python_calculator(tools, config):
    for tool in ("galata-signals", "galata-signals-commit", "galata-quant-signals"):
        tools.exits(tool, 0)
    said = derive_the_signals(str(config))
    asked = [c["argv"][0] for c in tools.calls("galata-quant-signals")]
    assert asked == ["carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro"]
    assert list(said) == asked
    # No varcov or backtest, no Python calculator and no commit step.
    assert "varcov" not in asked and "backtest" not in asked
    assert tools.calls("galata-signals") == [] and tools.calls("galata-signals-commit") == []


def the_status_of_realvol_is_read_as_the_covariance_is(tools, config):
    # realvol is tenth: it has nothing new, the others wrote.
    tools.exits("galata-quant-signals", *([0] * 9), 3, 0)
    said = derive_the_signals(str(config))
    assert said["realvol"].startswith("nothing to do")
    assert said["macro"].startswith("galata-quant-signals said its piece")
    realvol = tools.calls("galata-quant-signals")[9]
    assert realvol["argv"] == ["realvol", "--var", str(_runner.REPO / "var"), "--config", str(signals.DECLARED)]


def a_signal_with_no_writer_or_two_is_refused(tools, config, monkeypatch):
    monkeypatch.setattr(signals, "RUST", ("carry",))
    monkeypatch.setattr(signals, "PYTHON", ("carry", "jumps"))
    with pytest.raises(_runner.Broken, match="each signal needs one writer"):
        derive_the_signals(str(config))
    assert tools.calls("galata-signals") == [] and tools.calls("galata-quant-signals") == []


def the_lists_as_committed_give_each_signal_one_writer():
    assert sorted(signals.PYTHON + signals.RUST) == sorted(signals.CALCULATORS)
    assert signals.PYTHON == ()
