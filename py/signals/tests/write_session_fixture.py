"""Write what `sessions.py` answers for every hour of two years, for the Rust session rule to be held to.

    py/signals/.venv/bin/python py/signals/tests/write_session_fixture.py

Writes `crates/galata-signals/tests/fixture/expected/globex_external_hours.txt`:
one line per UTC day of 2026 and 2027, the date and 24 characters, `1` where
`sessions.external` says the Globex session is open at that UTC hour's start
and `0` where it does not. The session is constant over a UTC hour
(`sessions._external_hour`), so the hours are every case there is.

Run by hand when the rule or the closures change; two runs write the same bytes.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

from galata_signals import sessions

OUT = Path(__file__).resolve().parents[3] / "crates/galata-signals/tests/fixture/expected/globex_external_hours.txt"
FIRST, LAST = datetime(2026, 1, 1, tzinfo=UTC), datetime(2027, 12, 31, tzinfo=UTC)


def main() -> None:
    lines = ["# sessions.external at each UTC hour's start: written by py/signals/tests/write_session_fixture.py"]
    day = FIRST
    while day <= LAST:
        hours = "".join("1" if sessions.external(day + timedelta(hours=h)) else "0" for h in range(24))
        lines.append(f"{day:%Y-%m-%d} {hours}")
        day += timedelta(days=1)
    OUT.write_text("\n".join(lines) + "\n")
    print(f"{len(lines) - 1} days to {OUT}")


if __name__ == "__main__":
    main()
