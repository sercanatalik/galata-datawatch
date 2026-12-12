"""This machine's backup settings, from var/backup.toml (add-state-backup).

    python3 scripts/lib/backup_conf.py <var/backup.toml> rest
    python3 scripts/lib/backup_conf.py <var/backup.toml> --jobs

    # var/backup.toml, machine-local, never committed:
    rest = "http://<the backup host's tailnet name>:8100"

`rest` prints the rest-server's address; `--jobs` each backup job this machine
runs, one per line: records, market and the weekly restore-test. Exits
3, printing nothing, where there is no var/backup.toml.

A `reference` line, which named the reference store while it had a backup
job, is accepted and read by nothing, so a file written before the job was
retired does not stop the other backups.
"""

import pathlib
import sys
import tomllib

path = pathlib.Path(sys.argv[1])
if not path.is_file():
    sys.exit(3)
conf = tomllib.loads(path.read_text())
unknown = set(conf) - {"rest", "reference"}
if unknown:
    sys.exit(f"{path} names {', '.join(sorted(unknown))}, which no backup job reads (rest)")
ask = sys.argv[2]
if ask == "--jobs":
    print("records\nmarket\nrestore-test")
elif ask == "rest":
    rest = conf.get("rest", "")
    if not rest.startswith(("http://", "https://")):
        sys.exit(f"{path}: rest must be the backup host's rest-server, http(s)://<host>:<port>")
    print(rest.rstrip("/"))
else:
    sys.exit(f"unknown question {ask}")
