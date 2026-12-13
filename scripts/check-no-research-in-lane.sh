#!/usr/bin/env bash
#
# No research library and no Python signals calculator in the scheduling lane
# (retire-galata-research-from-production, design D7).
#
# Every signal is computed and committed by `galata-quant-signals`. The Python
# calculator, `py/signals` (`galata-signals`, package `galata_signals`), stays
# in the repository as a development oracle, run from a developer's
# environment; it pins galata-research, which is private. Production runs
# neither, and the flows image is built from this tree alone. This fails, and
# names the line, when that stops being true:
#
#   1. A FLOW OR THE RUNNER NAMES THE PYTHON CALCULATOR. Any file under
#      py/flows naming `galata-signals` or `galata_signals`, docstrings
#      included: `galata-signals-commit` and `galata-signals-compare` are the
#      Python hand-off and the oracle's comparison, and neither is a flow's.
#      `galata-quant-signals` is the lane's calculator and does not match.
#   2. THE IMAGE INSTALLS THE RESEARCH LIBRARY. deploy/container/
#      Containerfile.flows naming `galata-research`, `galata_research`,
#      `galata-history`, a `RESEARCH_` build argument, or `py/signals`, comments
#      included. One file of that folder is the exception: `signals.toml`, the
#      declared horizons the flows hand the Rust calculator, which is data and
#      installs nothing.
#
# WHAT THIS CANNOT CHECK: what a built image holds. Task 4.5 of that change
# searches the image for an installed `galata_research` or `galata_signals`.
#
# Usage: check-no-research-in-lane.sh [root]

set -euo pipefail
ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"

python3 - "$ROOT" <<'PY'
import pathlib, re, sys

root = pathlib.Path(sys.argv[1])
flows = root / "py" / "flows"
image = root / "deploy" / "container" / "Containerfile.flows"
CALCULATOR = re.compile(r"galata[-_]signals")
RESEARCH = re.compile(r"galata[-_]research|galata-history|RESEARCH_|py/signals(?!/signals\.toml\b)")

problems = []
files = sorted(flows.rglob("*.py"))
if not files:
    problems.append(f"{flows}: no flows to check — a guard over nothing is green for the wrong reason")
if not image.is_file():
    problems.append(f"{image}: no image definition to check")
else:
    files.append(image)

for path in files:
    rule = RESEARCH if path == image else CALCULATOR
    what = "the research library or py/signals" if path == image else "the Python signals calculator"
    for number, line in enumerate(path.read_text().splitlines(), 1):
        found = rule.search(line)
        if found:
            problems.append(f"{path.relative_to(root)}:{number}: names {found.group(0)!r}, {what}: {line.strip()}")

if problems:
    print("check-no-research-in-lane:", file=sys.stderr)
    for p in problems:
        print(f"  {p}", file=sys.stderr)
    sys.exit(1)
print(f"no research in the lane: ok. {len(files) - 1} flow modules name no Python calculator; the flows image names no research library")
PY
