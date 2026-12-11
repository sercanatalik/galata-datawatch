"""This machine's deployment role and leaf settings, from var/deployment.toml.

    python3 scripts/lib/deployment.py <root>

Prints four lines, `role`, `leaf_listen` (yes|no), `leaf_remote` (a host
name, or empty) and `tape_source` (`<host>:<path>`, or empty), or refuses
with exit 2 and the reason on stderr.

The file is the machine's own and untracked (feed-dev-from-production-markets,
design D4). Absent, the machine is production with no leaf, which is every
deployment before this change. Read by the launchers alone: no service's
configuration carries it, because every service's parser rejects unknown
tables.

    [deployment]
    role = "production"        # or "development"

    [leaf]
    listen = true              # production: accept development's leaf
    remote = "<host>"          # development: dial production as dev-feed

    [tape]
    source = "<host>:<path>"   # development: production's tape, copied hourly
"""
import pathlib
import sys
import tomllib

ROLES = ("production", "development")


def refuse(why: str) -> None:
    print(f"deployment: {why}", file=sys.stderr)
    sys.exit(2)


def main() -> None:
    path = pathlib.Path(sys.argv[1]) / "var" / "deployment.toml"
    if not path.exists():
        print("production\nno\n\n")
        return
    try:
        doc = tomllib.loads(path.read_text())
    except tomllib.TOMLDecodeError as e:
        refuse(f"{path} does not parse: {e}")
    unknown = set(doc) - {"deployment", "leaf", "tape"}
    if unknown:
        refuse(f"{path} has tables this does not read: {', '.join(sorted(unknown))}")
    role = doc.get("deployment", {}).get("role", "production")
    if role not in ROLES:
        refuse(f"{path}: role is {role!r}; it must be one of {', '.join(ROLES)}")
    leaf = doc.get("leaf", {})
    extra = set(leaf) - {"listen", "remote"}
    if extra:
        refuse(f"{path}: [leaf] has settings this does not read: {', '.join(sorted(extra))}")
    listen = leaf.get("listen", False)
    remote = leaf.get("remote", "")
    if not isinstance(listen, bool):
        refuse(f"{path}: [leaf] listen must be true or false")
    if not isinstance(remote, str) or any(c in remote for c in "/:@ "):
        refuse(f"{path}: [leaf] remote must be a host name alone, with no scheme, port or user")
    if role == "development":
        if listen:
            refuse(f"{path}: a development broker dials production; it does not listen for a leaf")
        if not remote:
            refuse(f"{path}: a development deployment needs [leaf] remote, production's host name, to receive its market data")
    if role == "production" and remote:
        refuse(f"{path}: a production broker listens for development; it dials no leaf")
    tape = doc.get("tape", {})
    if set(tape) - {"source"}:
        refuse(f"{path}: [tape] has settings this does not read: {', '.join(sorted(set(tape) - {'source'}))}")
    source = tape.get("source", "")
    if source and (not isinstance(source, str) or ":" not in source or not source.split(":", 1)[1].startswith("/")):
        refuse(f"{path}: [tape] source must be <host>:<absolute path>, production's tape over ssh")
    if source and role != "development":
        refuse(f"{path}: only a development deployment copies production's tape; production writes its own")
    print(f"{role}\n{'yes' if listen else 'no'}\n{remote}\n{source}")


main()
