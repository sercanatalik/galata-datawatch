"""Derive the market-data signals. Every 30 minutes, at :15 and :45.

**Each signal has one writer, and no figure is computed here**
(design/roadmap.md, Tier 16). The signals run in one order — ``carry``,
``jumps``, ``liquidity`` and the rest, ``macro`` (every third hour)
last — each by ``galata-quant-signals <signal>``, which computes and commits
its own rows, as ``derive-the-covariance``'s does: no hand-off, no commit
step.

**No Python calculator.** Every signal moved to Rust
(``port-ten-signals-to-rust``, ``port-realvol-to-rust``), and the Python
writer left the lane and the image with it
(``retire-galata-research-from-production``). ``py/signals`` stays in the
repository as a development oracle, run from a developer's environment;
nothing here spawns it, which ``scripts/check-no-research-in-lane.sh``
holds. Giving a signal back to Python is a revert of that change and a
rebuild, not an edit here.

**Not the covariance.** ``varcov``'s EWMA horizons have one writer,
``derive-the-covariance`` (``galata-quant-signals``, ``covariance-signals``),
so ``varcov`` is not run here, nor ``backtest``, which reads ``varcov``'s
horizons from Python (``containerise-the-signals-lane``, design D2).

**The tape is the cursor.** The calculator computes only the horizons whose
bar has closed since the newest stored figure, and says ``nothing to do``
(exit 3) when none has; then there is nothing to commit. A missed run is
caught up by the next, for the newest bar: a signal is what was known at the
time, so history is not backfilled.

**One writer of the record at a time.** It holds ``galata-record`` like the
other writers, so it never reads a tape a projection is replacing. :15 and
:45 keep it clear of the projection at :40 and the watch at :05.
"""

from __future__ import annotations

from cereyan import Cron, flow, task

from . import _runner

# Skipped if not started 15 minutes after its slot (the record held, or no
# engine), rather than left to queue: the next run catches up the newest bar.
SCHEDULE = Cron("15,45 * * * *", timezone="UTC", start_deadline=900)

# The signals, in the order of a run, each written by galata-quant-signals.
CALCULATORS = ("carry", "jumps", "liquidity", "basis", "flow", "moments", "cascade", "leadlag", "activity", "realvol", "macro")
# The declared horizons, models and baselines: a committed file, named here
# rather than found by the calculator relative to wherever it is installed.
DECLARED = _runner.REPO / "py" / "signals" / "signals.toml"


@task(retries=0)
def compute_and_commit_signal(config: str, signal: str, var: str) -> str:
    return _runner.run("galata-quant-signals", [signal, "--var", var, "--config", str(DECLARED)], config)


@flow(
    name="derive-the-signals",
    schedule=SCHEDULE,
    max_concurrent=1,
    on_overlap="skip",
    resources={"galata-record": 1},
)
def derive_the_signals(config: str = str(_runner.CONFIG)) -> dict[str, str]:
    """Every signal by the Rust calculator, which commits. One that refuses
    does not stop the next; the run fails after all of them, naming each
    refusal, as `project-the-recent-days` does across venues."""
    said: dict[str, str] = {}
    refused: list[str] = []
    var = str(_runner.REPO / "var")
    for signal in CALCULATORS:
        try:
            said[signal] = compute_and_commit_signal(config, signal, var)
        except _runner.Refused as refusal:
            refused.append(f"{signal}: {refusal}")
    if refused:
        raise _runner.Broken("\n".join(refused))
    return said
