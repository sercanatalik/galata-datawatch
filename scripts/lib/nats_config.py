"""Build the broker's configuration folder for a deployment with a leaf.

    python3 scripts/lib/nats_config.py <root> <role> <listen:yes|no> <out-dir>

Copies config/nats-server.conf and config/nats-authorization.conf into
<out-dir>, puts the role's JetStream domain inside the server's `jetstream {}`
block, and writes `leaf.conf` beside them, included at the end:

- production (listen): a leaf listener on 7422, which the launcher publishes
  on the tailnet address alone;
- development: a remote whose URL is the environment variable
  GALATA_DEV_FEED_URL, built inside the container from dev-feed's password.

config/ itself is never edited (feed-dev-from-production-markets, design D4).
"""
import pathlib
import re
import sys

root, role, listen, out = sys.argv[1], sys.argv[2], sys.argv[3], pathlib.Path(sys.argv[4])
config = pathlib.Path(root) / "config"
out.mkdir(parents=True, exist_ok=True)
out.chmod(0o700)
(out / "nats-authorization.conf").write_text((config / "nats-authorization.conf").read_text())
text = (config / "nats-server.conf").read_text()
text, n = re.subn(
    r"(\njetstream \{\n(?:[^}]*\n))(\})",
    lambda m: m.group(1) + f"  domain: {role}\n" + m.group(2),
    text,
    count=1,
)
if n != 1:
    sys.exit("nats_config: the jetstream block of config/nats-server.conf was not found")
(out / "nats-server.conf").write_text(text + '\ninclude "leaf.conf"\n')
if listen == "yes":
    leaf = "leafnodes {\n  listen: 0.0.0.0:7422\n}\n"
else:
    leaf = "leafnodes {\n  remotes: [ { url: $GALATA_DEV_FEED_URL } ]\n}\n"
(out / "leaf.conf").write_text(leaf)
