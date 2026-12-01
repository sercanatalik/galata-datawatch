"""Keep galata-research's reference store current. Daily at 07:30 UTC.

**One tool, and no figure here.** ``galata-fetch update`` (galata-research,
at the commit ``py/signals`` pins) brings each declared series of published
archives from the day after its last good day through yesterday, and the
FOMC and BLS calendars. The archives are the venues' public daily files
(settled point 8 of galata-research: never a live API, never an account).
It reads and writes galata-research's store, never the record, so it holds
no ``galata-record``.

**The store is the cursor.** Its manifest says which days are held, so a
missed run is caught up by the next, and a day asked before the venue
published it is asked again. 07:30 is after Binance publishes the previous
UTC day, and clear of the lane's :05, :15, :20, :40 and :45.

**The contact comes from the operator's own file.** bls.gov is asked only
with ``GALATA_CONTACT``. When ``reference.local.toml`` beside the configuration
the job is given (``var/`` natively, the copied configuration folder in the
container; untracked either way) sets ``contact``, this job passes it to
``galata-fetch`` alone, so
BLS's calendars (its archives and its schedule of the year ahead) refresh
daily; without it the BLS events already held are kept and not refreshed. The
contact is the operator's address, sent in bls.gov's User-Agent: no line of
the tool's output that holds it is returned or raised, and no file here holds
it (`add-jump-risk-signal`, design D7).
"""

from __future__ import annotations

import tomllib
from pathlib import Path

from cereyan import Cron, flow, task

from . import _runner

# Skipped if not started an hour after its slot (no engine or processor
# free), rather than left to queue: the next day's run reads the manifest and
# catches up.
SCHEDULE = Cron("30 7 * * *", timezone="UTC", start_deadline=3600)

# galata-research's store: the sibling checkout, as py/signals' pin names it.
REFERENCE = _runner.REPO.parent / "galata-research" / "var" / "reference"
# The operator's contact for bls.gov: an untracked file, never the deployment configuration (capture refuses
# an unknown table there) and never the vault (it is not a credential). It is `reference.local.toml` beside the
# configuration the job is given: `var/` natively, `/app/config/` in the jobs lane's container, which copies it
# there with the configuration (containerise-the-signals-lane D4). Set only by a test.
CONTACT_FILE: Path | None = None
CONTACT_NAME = "reference.local.toml"


def contact_file(config: str | Path) -> Path:
    """Where the operator's contact is read: `reference.local.toml` beside `config`."""
    return CONTACT_FILE if CONTACT_FILE is not None else Path(config).resolve().parent / CONTACT_NAME


def contact(config: str | Path = _runner.CONFIG) -> str | None:
    """`contact` from the operator's file, or None when the file or the key is absent."""
    path = contact_file(config)
    if not path.is_file():
        return None
    with path.open("rb") as fh:
        value = tomllib.load(fh).get("contact")
    return value.strip() or None if isinstance(value, str) else None


def _without(text: str, secret: str | None) -> str:
    """`text` less every line holding `secret`."""
    if not secret:
        return text
    return "\n".join(line for line in text.splitlines() if secret not in line)


@task(retries=0)
def fetch(config: str) -> str:
    if not REFERENCE.is_dir():
        raise _runner.Broken(f"no reference store at {REFERENCE}: seed it once with galata-fetch in galata-research")
    who = contact(config)
    try:
        said = _runner.run(
            "galata-fetch", ["update"], config, paths={"GALATA_REFERENCE": REFERENCE}, env={"GALATA_CONTACT": who} if who else None
        )
    except _runner.Refused as refusal:
        raise type(refusal)(_without(str(refusal), who)) from None
    return _without(said, who)


@flow(name="update-the-reference", schedule=SCHEDULE, max_concurrent=1, on_overlap="skip")
def update_the_reference(config: str = str(_runner.CONFIG)) -> str:
    """Every declared series up to yesterday; a failed day fails the run, and tomorrow's asks again."""
    return fetch(config)
