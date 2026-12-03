"""The vault names one venue's galata-exec or its guard reads, one per line
(add-hyperliquid-algo-execution).

    python3 scripts/lib/exec_vars.py <config.toml> <venue> exec
    python3 scripts/lib/exec_vars.py <config.toml> <venue> guard
    python3 scripts/lib/exec_vars.py <config.toml> --venues

galata-exec: its API wallet's key, the master's address, the ledger's
fingerprint key (its sub-accounts are resolved through the ledger's
bindings), and its `exec` bus password. The guard: its own API wallet's key,
the master's address and the fingerprint key, and no bus password: it reads
galata-exec's heartbeat from the status folder and the venue alone.

Read from the deployment's `[exec.<venue>]` and `[ledger]` so the token
minted for each (`mint-service-tokens.sh`) and the names the service asks for
(`run-service.sh`) come from one place. Names only.

`--venues` prints every venue `[exec]` declares. Exits 3, printing nothing,
where the configuration declares no `[exec]` for the venue, or none at all.
"""

import pathlib
import sys
import tomllib

config = tomllib.loads(pathlib.Path(sys.argv[1]).read_text())
execs = config.get("exec") or {}
if sys.argv[2] == "--venues":
    if not execs:
        sys.exit(3)
    print("\n".join(sorted(execs)))
    sys.exit(0)
venue, role = sys.argv[2], sys.argv[3]
table = execs.get(venue)
if not table:
    sys.exit(3)
ledger = config.get("ledger") or {}
master = (ledger.get("account") or {}).get(table.get("master", ""), {})
key = table["agent_key_var"] if role == "exec" else table["guard_key_var"]
names = [key, master.get("address_var"), ledger.get("fingerprint_key_var")]
if role == "exec":
    names.append("GALATA_BROKER_PASSWORD_EXEC")
missing = [n for n in names if not n]
if missing:
    sys.exit(f"[exec.{venue}] names a master the ledger does not declare, or [ledger] names no fingerprint key")
print("\n".join(names))
