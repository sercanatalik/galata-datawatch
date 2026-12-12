"""The tokens galata-markets forwards the desk's requests with, by name.

    python3 scripts/lib/forward_vars.py <composed configuration>

Prints one name per line: GALATA_MARKETS_UPSTREAM_WATCHER where
`[markets.forward] watcher` is declared, GALATA_MARKETS_UPSTREAM_VOICE where
`voice` is (tailnet-admission, design D9). Nothing where neither is, which is
every deployment before this and the committed configuration.

Names, never values. The launcher hands galata-markets these beside its other
secrets, the minting script lets its vault token read them, and the list of
required secrets names them: all three from here, so they cannot disagree. A
service forwarded to is one whose token the vault holds; a start with the
address declared and no token in the vault is refused by the launcher, by
name, as for any secret.
"""
import sys
import tomllib

NAMES = {"watcher": "GALATA_MARKETS_UPSTREAM_WATCHER", "voice": "GALATA_MARKETS_UPSTREAM_VOICE"}


def main() -> None:
    with open(sys.argv[1], "rb") as file:
        document = tomllib.load(file)
    forward = (document.get("markets") or {}).get("forward")
    if not isinstance(forward, dict):
        return
    for key, name in NAMES.items():
        if key in forward:
            print(name)


if __name__ == "__main__":
    main()
