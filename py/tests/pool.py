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
# The file the flows container is sized from (scripts/run-service.sh reads a
# copy of it in var/). cereyan 3.5 applies max_engines as given, even above the
# CPU count, so the ceiling is the lane's to hold: every run spawns a binary
# that works on the container's CPUs, and a container resized there without
# the pool following fails here.
CONTAINERS = LANE.parent / "config" / "containers.conf.example"


def container_cpus() -> int:
    for line in CONTAINERS.read_text().splitlines():
        fields = line.split()
        if fields and fields[0] == "flows":
            assert len(fields) == 3 and fields[1].isdigit(), f"cannot read the flows line of {CONTAINERS}: {line!r}"
            return int(fields[1])
    raise AssertionError(f"{CONTAINERS} has no flows line")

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


def every_run_that_can_execute_at_once_has_a_warm_engine_and_one_to_spare():
    server = settings()["server"]
    flows = [f for fs in flows_by_module().values() for f in fs]
    assert len(flows) >= 8, sorted(f.name for f in flows)
    assert server.get("engine_scope") == "project", "engines must serve every module of the lane"
    # An isolated flow starts an engine per run, outside the shared pool.
    assert [f.name for f in flows if f.options.get("isolated")] == []
    unheld = [f.name for f in flows if f.holds_processor is False]
    needed = server["max_engines"] + len(unheld) + 1
    assert server["warm_engines"] >= needed, (
        f"{server['warm_engines']} warm engines, but {server['max_engines']} processors"
        f" + {len(unheld)} runs that hold none {sorted(unheld)} + 1 spare need {needed}"
    )


def a_retrying_writer_leaves_a_processor_for_every_flow_that_holds_no_record():
    flows = [f for fs in flows_by_module().values() for f in fs]
    readers = [f.name for f in flows if f.schedules and "galata-record" not in f.resources]
    processors = settings()["server"]["max_engines"]
    assert processors >= 1 + len(readers), f"{processors} processors for one writer and {sorted(readers)}"
    cpus = container_cpus()
    assert processors <= cpus, (
        f"{processors} processors, but the flows container has {cpus} CPUs and every run is a binary working on them"
    )


def every_writer_holds_the_one_unit_of_the_record():
    flows = {f.name: f for fs in flows_by_module().values() for f in fs}
    assert WRITERS <= set(flows), sorted(WRITERS - set(flows))
    for name in WRITERS:
        assert flows[name].resources == {"galata-record": 1}, name
    assert settings()["resources"] == {"galata-record": 1}
