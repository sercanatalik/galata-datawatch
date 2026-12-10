#!/usr/bin/env bash
#
# ONLY galata-exec LINKS DERIVE'S ORDER ENCODER (add-derive-algo-execution,
# task 7.2, design D4).
#
# `crates/galata-exec/src/derive_sign.rs` signs Derive trade-module actions:
# with a session key, it makes an order the venue will match. Nothing but
# galata-exec should be able to do that, so two rules:
#
#   1. NO OTHER WORKSPACE CRATE LINKS galata-exec INTO WHAT IT SHIPS: no
#      normal or build dependency on it. A dev dependency links it into that
#      crate's test binaries alone, which sign nothing real: galata-markets
#      and galata-algo hold one each, for their end-to-end tests against
#      galata-exec's stand-ins. The manifests are read with `cargo metadata
#      --no-deps`, which resolves nothing and writes no lockfile, so a planted
#      edge cannot leave Cargo.lock changed behind it.
#
#   2. THE ENCODER IS NOT COPIED. The action's type string and the trade
#      module's address appear in `derive_sign.rs` alone, across every crate's
#      sources and examples. A second encoder would not need the first.
#
# Usage: check-encoder-reach.sh [check|plant] [root]

set -euo pipefail

VERB=check
if [[ $# -gt 0 ]]; then
    case "$1" in check|plant) VERB="$1"; shift ;; esac
fi
ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
PLANT="$ROOT/crates/galata-margin/Cargo.toml"
ENCODER="crates/galata-exec/src/derive_sign.rs"

if [[ "$VERB" == plant ]]; then
    python3 - "$PLANT" <<'PLANTPY'
import sys, pathlib
path = pathlib.Path(sys.argv[1])
text = path.read_text()
marker = "[dependencies]\n"
assert marker in text, "the plant's target moved — the PLANT is wrong, not the guard"
at = text.index(marker) + len(marker)
path.write_text(text[:at] + 'galata-exec = { path = "../galata-exec" }  # planted by check-encoder-reach.sh\n' + text[at:])
PLANTPY
    echo "planted in $PLANT" >&2
    exit 0
fi

cd "$ROOT"
failed=0

# 1. Who depends on galata-exec.
if ! metadata=$(cargo metadata --no-deps --format-version 1 --offline 2>&1); then
    echo "check-encoder-reach: cargo could not read the workspace's manifests, so who links galata-exec is unknown:" >&2
    echo "$metadata" | tail -3 | sed 's/^/    /' >&2
    exit 1
fi
reaching=$(METADATA="$metadata" python3 - <<'PY'
import json, os
meta = json.loads(os.environ["METADATA"])
for p in meta["packages"]:
    if p["name"] == "galata-exec":
        continue
    for d in p["dependencies"]:
        if d["name"] == "galata-exec" and d["kind"] != "dev":
            print(f"{p['name']} ({d['kind'] or 'normal'})")
PY
)
if [[ -n "$reaching" ]]; then
    echo "check-encoder-reach: a crate other than galata-exec depends on it, and so can sign Derive orders:" >&2
    echo "$reaching" | sed 's/^/    /' >&2
    failed=1
fi

# 2. The encoder's own constants, anywhere else.
copies=$(grep -rlE 'Action\(uint256 subaccountId|B8D20c2B7a1Ad2EE33Bc50eF10876eD3035b5e7b' \
    --include='*.rs' crates | grep -vx "$ENCODER" || true)
if [[ -n "$copies" ]]; then
    echo "check-encoder-reach: the trade-module action's type or address appears outside $ENCODER:" >&2
    echo "$copies" | sed 's/^/    /' >&2
    failed=1
fi

if [[ $failed -ne 0 ]]; then
    echo "  Only galata-exec signs Derive orders: no other crate links it, and no other" >&2
    echo "  file encodes the trade module's action." >&2
    exit 1
fi

echo "encoder reach: ok. no crate but galata-exec ships it, and the encoder is in one file"
