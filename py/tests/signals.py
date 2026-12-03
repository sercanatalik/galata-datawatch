"""The signal flow: two tools in order, and the second only when the first wrote."""

from __future__ import annotations

import pytest

from flows import _runner
from flows import signals
from flows.signals import derive_the_signals


def no_commit_follows_nothing_new(tools, config):
    tools.exits("galata-signals", 3)
    tools.exits("galata-signals-commit", 0)
    said = derive_the_signals(str(config))
    assert all(said[s].startswith("nothing to do") for s in ("carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro", "jump_risk"))
    assert tools.calls("galata-signals-commit") == []


def a_written_file_is_committed(tools, config):
    tools.exits("galata-signals", 0)
    tools.exits("galata-signals-commit", 0)
    said = derive_the_signals(str(config))
    assert set(said) == {s + c for s in ("carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro", "jump_risk") for c in ("", " commit")}
    calls = tools.calls("galata-signals")
    first = calls[0]
    commits = tools.calls("galata-signals-commit")
    assert [c["argv"][0] for c in calls] == list(("carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro", "jump_risk"))
    assert [c["argv"][0] for c in commits] == [str(signals.STAGING / f"{s}.arrow") for s in ("carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro", "jump_risk")]
    assert first["argv"][first["argv"].index("--out") + 1] == str(signals.STAGING / "carry.arrow")
    assert first["argv"][-1] == str(signals.DECLARED)
    commit = commits[0]
    # A built environment, nothing inherited, for both.
    assert set(commit["env"]) <= {"GALATA_CONFIG", "PATH", "RUST_LOG", "NO_COLOR", "PWD", "SHLVL", "_"}


def a_refused_commit_fails_the_run(tools, config):
    tools.exits("galata-signals", 0)
    tools.exits("galata-signals-commit", 2)
    with pytest.raises(_runner.Broken, match="galata-signals-commit exited 2"):
        derive_the_signals(str(config))


def a_broken_carry_does_not_cost_the_jumps(tools, config):
    tools.exits("galata-signals", 1, 0)  # carry broken, the rest fine
    tools.exits("galata-signals-commit", 0)
    with pytest.raises(_runner.Broken, match="carry: galata-signals exited 1"):
        derive_the_signals(str(config))
    assert [c["argv"][0] for c in tools.calls("galata-signals-commit")] == [str(signals.STAGING / f"{s}.arrow") for s in ("jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro", "jump_risk")]


def the_covariance_is_not_derived_here(tools, config):
    tools.exits("galata-signals", 3)
    derive_the_signals(str(config))
    asked = [c["argv"][0] for c in tools.calls("galata-signals")]
    assert "varcov" not in asked and "backtest" not in asked and asked[-1] == "jump_risk"


def a_missing_calculator_names_its_sync(tools, config, tmp_path, monkeypatch):
    monkeypatch.setattr(_runner, "SIGNALS", tmp_path / "nowhere")
    with pytest.raises(_runner.Broken, match="uv sync --project py/signals"):
        derive_the_signals(str(config))


def the_signal_flow_holds_the_record():
    assert derive_the_signals.options["resources"] == {"galata-record": 1}


def the_calculators_are_given_the_reference_store(tools, config):
    from flows.reference import REFERENCE

    tools.exits("galata-signals", 3)
    derive_the_signals(str(config))
    calls = tools.calls("galata-signals")
    assert calls and all(c["env"]["GALATA_REFERENCE"] == str(REFERENCE.resolve()) for c in calls)
    assert all("GALATA_CONTACT" not in c["env"] for c in calls)
