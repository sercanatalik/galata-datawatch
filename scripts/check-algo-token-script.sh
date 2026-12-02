#!/usr/bin/env bash
#
# algo-token.sh hands an algo's token to the vault and to nothing else
# (add-algo-runner, task 3.4).
#
# Against a stub gv: the token arrives on gv's standard input, 32 bytes as hex,
# and is in no argument, none of the script's output and no file; what is
# printed is its SHA-256 and the variable it is stored as; a vault that
# refuses it leaves it nowhere and prints no digest; a name that is no algo's
# is refused before anything is made.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
mkdir "$T/bin" "$T/work"
cat > "$T/bin/gv" <<'STUB'
#!/usr/bin/env bash
if [[ "${1:-}" == "--version" ]]; then echo "gv 0.5.1"; exit 0; fi
printf '%s\n' "$@" > "$GV_STUB_DIR/args"
cat > "$GV_STUB_DIR/stdin"
exit "$GV_STUB_EXIT"
STUB
chmod +x "$T/bin/gv"

# run <gv's exit status> <name>
#
# **Its output is read through a pipe, not a file.** On Linux /dev/stderr is
# /proc/self/fd/2: a token sent to it by `tee /dev/stderr` reopens a file the
# output was redirected to, truncating it, and the script's next lines are
# written over the token at the shell's own offset, so the file never shows
# it. A pipe has no offset to write over. (On macOS /dev/stderr duplicates the
# descriptor, and both ways see it.) `pipefail` keeps the script's status.
run() {
    (cd "$T/work" && env GALATA_VAULT_BIN="$T/bin" GV_STUB_DIR="$T" GV_STUB_EXIT="$1" \
        GALATA_VAULT_ENV=test-project/mainnet \
        "$ROOT/scripts/algo-token.sh" "$2" 2>&1) | cat > "$T/out"
}

# in_a_file <value>: any file under the scratch folder but gv's own record.
in_a_file() {
    grep -r -l -F -- "$1" "$T" --exclude=stdin 2>/dev/null | grep -q .
}

sha256() {
    python3 -c 'import hashlib, sys; print(hashlib.sha256(sys.stdin.buffer.read()).hexdigest())'
}

problems=()

# A vault that takes the token.
run 0 a-1 || problems+=("a vault that took the token was reported as refusing it: $(cat "$T/out")")
token="$(cat "$T/stdin" 2>/dev/null || true)"
if [[ ! "$token" =~ ^[0-9a-f]{64}$ ]]; then
    problems+=("gv's standard input did not hold one token of 32 bytes as hex")
else
    asked="$(tr '\n' ' ' < "$T/args")"
    [[ "$asked" == "set GALATA_MARKETS_TOKEN_ALGO_A_1 --env test-project/mainnet " ]] ||
        problems+=("gv was asked something else: $asked")
    if grep -q -F -- "$token" "$T/args"; then problems+=("the token is in gv's arguments"); fi
    if grep -q -F -- "$token" "$T/out"; then problems+=("the token is in the script's output"); fi
    if in_a_file "$token"; then problems+=("the token is in a file"); fi
    digest="$(printf '%s' "$token" | sha256)"
    grep -q -F -- "token_sha256: $digest" "$T/out" || problems+=("the token's SHA-256 was not printed")
fi

# A vault that refuses it.
rm -f "$T/stdin" "$T/args"
if run 1 a-1; then problems+=("a vault that refused the token was reported as storing it"); fi
grep -q 'nothing was stored' "$T/out" || problems+=("a refusal did not say nothing was stored")
if grep -q 'token_sha256' "$T/out"; then problems+=("a refused token's digest was printed"); fi
refused="$(cat "$T/stdin" 2>/dev/null || true)"
if [[ -n "$refused" ]] && in_a_file "$refused"; then problems+=("a refused token is in a file"); fi

# Names that are no algo's: refused before gv is asked anything.
for bad in "a.1" "$(printf 'a%.0s' {1..41})"; do
    rm -f "$T/stdin" "$T/args"
    if run 0 "$bad"; then problems+=("the name $bad was taken"); fi
    [[ ! -e "$T/args" ]] || problems+=("gv was asked to store a token for $bad")
done

if (( ${#problems[@]} )); then
    printf 'check-algo-token-script.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-algo-token-script.sh: ok — the token reaches gv's standard input only, its SHA-256 is printed, and a refused token is kept nowhere"
