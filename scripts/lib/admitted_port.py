"""The port galata-markets' listener admitted by tailnet login is published on.

    python3 scripts/lib/admitted_port.py <composed configuration>

Prints the port `[markets.admitted] listen` names, or nothing where the
document declares no such table: the launcher then publishes no such port
(tailnet-admission). One source, so the port the container publishes on this
machine's loopback is always the one galata-markets listens on inside it.

A `listen` that is not `<address>:<port>` is refused, exit 2, with the reason
on stderr: galata-markets would refuse its start for it, and the launcher says
so first.
"""
import sys
import tomllib


def main() -> None:
    with open(sys.argv[1], "rb") as file:
        document = tomllib.load(file)
    admitted = (document.get("markets") or {}).get("admitted")
    if admitted is None:
        return
    listen = admitted.get("listen") if isinstance(admitted, dict) else None
    port = listen.rsplit(":", 1)[-1] if isinstance(listen, str) and ":" in listen else ""
    if not (port.isascii() and port.isdigit() and 1 <= int(port) <= 65535):
        print("[markets.admitted] listen names no port: it is <address>:<port>", file=sys.stderr)
        sys.exit(2)
    print(int(port))


if __name__ == "__main__":
    main()
