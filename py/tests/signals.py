"""The signal flow: every signal by galata-quant-signals, which commits, in order; no Python calculator."""

from __future__ import annotations

import pytest

from flows import _runner
from flows import signals
from flows.signals import derive_the_signals


ORDER = ["carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro"]


def a_run_runs_every_signal_in_order_by_the_rust_calculator(tools, config):
    tools.exits("galata-quant-signals", 0)
    said = derive_the_signals(str(config))
    calls = tools.calls("galata-quant-signals")
    asked = [c["argv"][0] for c in calls]
    assert asked == ORDER == list(signals.CALCULATORS)
    assert list(said) == asked
    # No varcov (derive-the-covariance's) and no backtest.
    assert "varcov" not in asked and "backtest" not in asked
    for call in calls:
        assert call["argv"][1:] == ["--var", str(_runner.REPO / "var"), "--config", str(signals.DECLARED)]
        # A built environment, nothing inherited.
        assert set(call["env"]) <= {"GALATA_CONFIG", "PATH", "RUST_LOG", "NO_COLOR", "PWD", "SHLVL", "_"}


def no_failure_when_a_signal_has_nothing_new(tools, config):
    # realvol is tenth: it has nothing new, the others wrote.
    tools.exits("galata-quant-signals", *([0] * 9), 3, 0)
    said = derive_the_signals(str(config))
    assert said["realvol"].startswith("nothing to do")
    assert said["macro"].startswith("galata-quant-signals said its piece")


def a_broken_calculator_does_not_cost_the_next(tools, config):
    tools.exits("galata-quant-signals", 1, 0)  # carry broken, the rest fine
    with pytest.raises(_runner.Broken, match="carry: galata-quant-signals exited 1"):
        derive_the_signals(str(config))
    assert [c["argv"][0] for c in tools.calls("galata-quant-signals")] == ORDER


def every_refusal_is_named(tools, config):
    tools.exits("galata-quant-signals", 1, 0, 2, 0)  # carry broken, liquidity a bad argument
    with pytest.raises(_runner.Broken) as refused:
        derive_the_signals(str(config))
    said = str(refused.value)
    assert "carry: galata-quant-signals exited 1" in said
    assert "liquidity: galata-quant-signals exited 2" in said
    assert "jumps" not in said


def a_missing_calculator_names_its_build(tools, config, tmp_path, monkeypatch):
    monkeypatch.setattr(_runner, "RELEASE", tmp_path / "nowhere")
    with pytest.raises(_runner.Broken, match="cargo build --release"):
        derive_the_signals(str(config))


def the_signal_flow_holds_the_record():
    assert derive_the_signals.options["resources"] == {"galata-record": 1}


def the_lane_has_no_python_calculator():
    assert set(_runner.TABLES) == {
        "galata-compact", "galata-tape-rebuild", "galata-retain", "galata-watch", "galata-quant-signals",
    }
    assert not hasattr(signals, "PYTHON") and not hasattr(_runner, "SIGNALS")
