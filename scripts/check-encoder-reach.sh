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
#   3. THE GUARD DOES NOT REACH THE ENCODER (task 7.10). The guard binary is
#      in galata-exec's crate, so the crate edge cannot tell; the modules can.
#      Every galata-exec module the guard binary names, and every module those
#      name, comments and test modules left out, must not include
#      `derive_sign` or the order code built on it. The guard cancels with
#      an authenticated request; a guard that could sign an order is no
#      guard.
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

# 3. The guard binary's module closure.
reached=$(python3 - "$ROOT/crates/galata-exec/src" <<'PY'
import pathlib, re, sys
src = pathlib.Path(sys.argv[1])
def shipped(path):
    text = path.read_text()
    cut = text.find("#[cfg(test)]")
    text = text if cut < 0 else text[:cut]
    return re.sub(r"//.*", "", text)
mods = {p.stem: shipped(p) for p in src.glob("*.rs") if p.stem != "lib"}
def refs(text):
    out = set(re.findall(r"\b(?:crate|galata_exec)::(\w+)", text))
    for group in re.findall(r"\b(?:crate|galata_exec)::\{([^}]*)\}", text):
        out |= {x.strip().split("::")[0] for x in group.split(",") if x.strip()}
    return {m for m in out if m in mods}
seen, todo = set(), list(refs(shipped(src / "bin" / "galata-exec-guard.rs")))
while todo:
    m = todo.pop()
    if m not in seen:
        seen.add(m)
        todo += list(refs(mods[m]))
forbidden = {"derive_sign", "derive_order", "derive_exec", "derive_renew", "derive_serve"}
print(" ".join(sorted(seen & forbidden)))
PY
)
if [[ -n "$reached" ]]; then
    echo "check-encoder-reach: the guard binary reaches Derive's order code: $reached" >&2
    failed=1
fi

if [[ $failed -ne 0 ]]; then
    echo "  Only galata-exec signs Derive orders: no other crate links it, and no other" >&2
    echo "  file encodes the trade module's action." >&2
    exit 1
fi

echo "encoder reach: ok. no crate but galata-exec ships it, the encoder is in one file, and the guard reaches none of it"
