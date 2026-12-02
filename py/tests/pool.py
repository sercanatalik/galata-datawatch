"""The engine pool is sized for the flows, and the record has one writer.

Read from declarations only, with no server: ``py/cereyan.toml`` and the
flows as discovered from ``py/flows``. The reasons for both numbers are in
``cereyan.toml``.
"""

from __future__ import annotations

import importlib
import tomllib
from pathlib import Path

from cereyan.flows import Flow

LANE = Path(__file__).resolve().parents[1]
# The container's CPUs (config/containers.conf.example). cereyan 3.5 applies
# max_engines as given, even above the CPU count, so this test holds the
# ceiling: every run spawns a binary that works on these CPUs.
CONTAINER_CPUS = 4
# The flows that write the archive or the tape.
WRITERS = {
    "compact-the-archive",
    "project-the-recent-days",
    "derive-the-covariance",
    "derive-the-signals",
    "rebuild-one-day",
}


def settings() -> dict:
    return tomllib.loads((LANE / "cereyan.toml").read_text())


def flows_by_module() -> dict[str, list[Flow]]:
    found: dict[str, list[Flow]] = {}
    for path in sorted((LANE / "flows").glob("*.py")):
        if path.name.startswith("_"):
            continue
        module = importlib.import_module(f"flows.{path.stem}")
        here = [v for v in vars(module).values() if isinstance(v, Flow)]
        if here:
            found[path.stem] = here
    return found


def every_flow_module_has_a_warm_engine():
    modules = flows_by_module()
    warm = settings()["server"]["warm_engines"]
    assert len(modules) >= 8, sorted(modules)
    assert warm >= len(modules), f"{len(modules)} flow modules, {warm} warm engines"


def a_retrying_writer_leaves_a_processor_for_every_flow_that_holds_no_record():
    flows = [f for fs in flows_by_module().values() for f in fs]
    readers = [f.name for f in flows if f.schedules and "galata-record" not in f.resources]
    processors = settings()["server"]["max_engines"]
    assert processors >= 1 + len(readers), f"{processors} processors for one writer and {sorted(readers)}"
    assert processors <= CONTAINER_CPUS, "more processors than the container's CPUs"


def every_writer_holds_the_one_unit_of_the_record():
    flows = {f.name: f for fs in flows_by_module().values() for f in fs}
    assert WRITERS <= set(flows), sorted(WRITERS - set(flows))
    for name in WRITERS:
        assert flows[name].resources == {"galata-record": 1}, name
    assert settings()["resources"] == {"galata-record": 1}
