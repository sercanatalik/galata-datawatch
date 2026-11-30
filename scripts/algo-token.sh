#!/usr/bin/env bash
#
# Make an algo's galata-markets token, put it in the vault, and print only its
# SHA-256 (add-algo-runner, design D4 and D5).
#
#   algo-token.sh <name>
#
#   name   the algo's name, as its record and its `algo:<name>` service name
#          it: a galata token of at most 40 characters
#
# **The token lives only in a pipe.** 32 random bytes, as hex, go to `gv set`
# on its standard input as GALATA_MARKETS_TOKEN_ALGO_<NAME>, the one secret the
# algo's container is handed; no argument, no file and no terminal holds it.
# If the vault does not take it, nothing is stored and no digest is printed.
#
# **galata-markets never holds it.** The operator gives the printed digest to
# the algo's record, which galata-markets reads, and the token is accepted
# from that moment with no restart:
#
#   PUT /v1/algos/<name>  {"strategy": ..., "alias": ..., "token_sha256": <printed>}
#
# Run again to rotate: the new digest replaces the old in the record while the
# algo is disabled, and the old token is refused from then on.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=scripts/lib/vault-tools.sh
source "$ROOT/scripts/lib/vault-tools.sh"

refuse() { echo "algo-token: $*" >&2; exit 1; }

[[ $# -eq 1 ]] || refuse "usage: algo-token.sh <name>"
name="$1"
[[ "$name" =~ ^[A-Za-z0-9_-]{1,40}$ ]] \
    || refuse "$name is not an algo's name: letters, digits, '-' and '_', at most 40"
var="GALATA_MARKETS_TOKEN_ALGO_$(printf '%s' "${name//-/_}" | tr '[:lower:]' '[:upper:]')"
is_env_name "$var" || refuse "$var cannot be a variable, so the algo could not be handed it"

gv="$(gv_tool)" || exit 1
env="$(vault_env)"

# 32 random bytes as hex, held in this shell's memory alone: `printf` is a
# builtin, so the token is in no process's arguments.
token="$(od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
[[ "$token" =~ ^[0-9a-f]{64}$ ]] || refuse "no random token could be read"

if ! printf '%s' "$token" | "$gv" set "$var" --env "$env" >/dev/null; then
    token=""
    refuse "the vault did not take the token; nothing was stored, and the token is gone"
fi
digest="$(printf '%s' "$token" | python3 -c 'import hashlib, sys; print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())')"
token=""
echo "stored as $var in $env."
echo "token_sha256: $digest"
echo "Give it to the record: PUT /v1/algos/$name {\"strategy\": ..., \"alias\": ..., \"token_sha256\": \"$digest\"}"
