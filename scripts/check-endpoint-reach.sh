#!/usr/bin/env bash
#
# Three rules about endpoints, none of which the compiler can hold.
#
#   1. NO ERROR MESSAGE CARRIES A URL. A keyed provider puts its key in the
#      URL PATH — `https://arb-mainnet.g.alchemy.com/v2/<KEY>` — so the URL is
#      the credential, and the usual remedy of stripping a query string
#      protects nothing. Every `#[error(...)]` message in this tree is checked
#      for a `{url}`-shaped field.
#
#      **The rule is absolute on purpose.** Most of these endpoints are
#      compiled-in public addresses that could safely print. A rule with an
#      exception is a rule nobody can check, and the exception is where the
#      next keyed URL will be added.
#
#   2. A `reqwest::Error` IS REDACTED WHERE IT IS BUILT. Measured on reqwest
#      0.13.5, its `Display` carries the whole URL, path and query.
#      `without_url()` removes it and costs nothing diagnostic. Applied at
#      construction, never at printing: a redaction that has to be applied at
#      every print site is one the missed site does not apply. So an error
#      variant holding a `reqwest::Error` is built by a constructor, and a
#      struct literal for one is refused.
#
#   3. `Endpoint::expose` IS CALLED ONLY WHERE SOMETHING CONNECTS. The whole
#      point of the type is that `Display` is the only other way out.
#
# Each file is read only as far as its first `#[cfg(test)]`: a test may name
# whatever it needs to assert about, and a violation appended after the tests
# is not a violation of the shipped code.
#
# Usage: check-endpoint-reach.sh [check|plant] [root]

set -euo pipefail

VERB=check
if [[ $# -gt 0 ]]; then
    case "$1" in check|plant) VERB="$1"; shift ;; esac
fi
ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
PLANT="$ROOT/crates/galata-datawatch/src/source/mod.rs"

if [[ "$VERB" == plant ]]; then
    # **Before the first `#[cfg(test)]`.** The check stops at the tests, so a
    # violation appended after them lands in the region it deliberately
    # ignores — and the planted run would pass while reporting the guard as
    # broken. That has happened in this tree.
    python3 - "$PLANT" <<'PLANTPY'
import sys, pathlib
path = pathlib.Path(sys.argv[1])
text = path.read_text()
violation = (
    "\n// planted by check-endpoint-reach.sh\n"
    "#[derive(Debug, thiserror::Error)]\n"
    "#[error(\"reaching {url}\")]\n"
    "pub struct Planted {\n"
    "    /// Where.\n"
    "    pub url: String,\n"
    "}\n"
)
marker = "#[cfg(test)]"
at = text.index(marker) if marker in text else len(text)
path.write_text(text[:at] + violation + text[at:])
PLANTPY
    echo "planted in $PLANT" >&2
    exit 0
fi

python3 - "$ROOT" <<'PY'
import pathlib, sys, re

# **Where the tests begin, however the attribute is spelled.**
#
# A literal `#[cfg(test)]` split misses `#[cfg(all(test, feature = "x"))]`,
# which a feature-gated test module needs — and the miss is silent and
# BACKWARDS: the tests get scanned as shipped code, so the guard goes red on an
# assertion written to prove its own rule.
TESTS = re.compile(r"#\[cfg\((?:test\)|all\(\s*test\b)")


def shipped_only(text):
    found = TESTS.search(text)
    return text[: found.start()] if found else text


root = pathlib.Path(sys.argv[1])

# Where a URL is allowed to leave the type: a client is built, or a socket is
# dialled. Nowhere else.
EXPOSE_ALLOWED = {
    # The repositories' password and the rest-server login, into restic's
    # environment, to the backup host (`Secret::expose`). Added 2026-12-02
    # with `add-state-backup`.
    "crates/galata-backup/src/job.rs",
    "crates/galata-datawatch/src/source/stream.rs",
    # The one signed GET every polled venue shares — the poll's `stream.rs`.
    # Added 2026-09-24 with `poll-a-venue`.
    "crates/galata-datawatch/src/source/poll.rs",
    # Where two `Secret`s become a signing key (`Secret::expose`, not
    # `Endpoint::expose` — see the note below). Added with `poll-a-venue`.
    "crates/galata-datawatch/src/adapters/rh_crypto/sign.rs",
    # Where a Derive session key's `Secret` becomes a signing key, and where a
    # new key's private half is written once, into the pipe to the vault
    # (`Secret::expose`). Added 2026-11-26 with `add-derive-account-ledger`.
    "crates/galata-datawatch/src/adapters/derive_xyz/sign.rs",
    # A Derive wallet's address into a signed request's header and body, to
    # the venue (`Secret::expose`). Added 2026-11-27 with
    # `add-derive-account-ledger`.
    "crates/galata-datawatch/src/adapters/derive_xyz/private.rs",
    # A Derive wallet's address, compared with the wallets the venue says its
    # session key is registered to, and printed nowhere (`Secret::expose`).
    # Added 2026-11-27 with `add-derive-account-ledger`.
    "crates/galata-datawatch/src/adapters/derive_xyz/accounts.rs",
    # A Derive wallet's address into the margin simulation's header, to the
    # venue, and a listed subaccount's id into its fingerprint, compared and
    # printed nowhere (`Secret::expose`). Added 2026-11-27 with
    # `add-cross-venue-margin-optimiser`.
    "crates/galata-margin/src/derive.rs",
    "crates/galata-datawatch/src/adapters/rh_chain/client.rs",
    "crates/galata-datawatch/src/venue/transport.rs",   # the accessor itself
    "crates/galata-datawatch/src/config/source.rs",     # Secret::expose lives here
    # The wiring, which hands the broker its password. It was the binary until
    # the same 253 lines became the library entry both binaries call.
    "crates/galata-datawatch/src/boot.rs",
    # The broker's own start, which hands the broker `bus-admin`'s password to
    # apply the stream table (`Secret::expose`). Added 2026-11-25 with
    # `add-bus-replay-window`.
    "crates/galata-datawatch/src/bin/galata-bus.rs",
    # galata-markets: its bus password, to the connection (`main.rs`), and a
    # client's token, compared with what a request presents and nowhere else
    # (`access.rs`). Added 2026-11-26 with `add-galata-markets`.
    "crates/galata-markets/src/main.rs",
    "crates/galata-markets/src/access.rs",
    # galata-markets: the watcher's and the voice service's tokens, to the
    # requests it forwards for the desk (`forward.rs`). Added 2026-12-12 with
    # `admit-desk-by-tailnet-login`.
    "crates/galata-markets/src/forward.rs",
    # galata-risk: its bus password, to the connection, and its galata-markets
    # token, to the requests it makes (`main.rs`). Added 2026-11-28 with
    # `add-risk-controls`.
    "crates/galata-risk/src/main.rs",
    # galata-paper: its bus password, to the connection (`main.rs`). Added
    # 2026-11-29 with `add-paper-trading`.
    "crates/galata-paper/src/main.rs",
    # The algo runner: the `algos` bus password, to the connection, and its
    # algo's galata-markets token, to the requests it makes (`Secret::expose`).
    # Added with `add-algo-runner`.
    "crates/galata-algo/src/run.rs",
    # Where a vault's bytes become a `Secret`, which is the same job
    # `config/source.rs` does for the environment. Added 2026-09-23 with
    # `VaultSecrets`.
    "crates/galata-datawatch-vault/src/lib.rs",
    # An account's address into an info request's body, to the venue
    # (`Secret::expose`). Added 2026-09-25 with `ledger-accounts-and-snapshots`.
    "crates/galata-datawatch/src/adapters/hyperliquid/client.rs",
    # An account's address into its stream's subscription frames, to the
    # venue, as `client.rs` puts it into a body (`Secret::expose`). Added
    # 2026-11-28 with `add-realtime-account-ledger`.
    "crates/galata-datawatch/src/adapters/hyperliquid/accounts.rs",
    # galata-exec: the master's address, parsed for the venue's reads and a
    # fingerprint, and an API wallet's key, into the signer (`run.rs`); its
    # bus password, to the connection (`bin/galata-exec.rs`)
    # (`Secret::expose`). Added 2026-12-02 with `add-hyperliquid-algo-execution`.
    "crates/galata-exec/src/run.rs",
    "crates/galata-exec/src/bin/galata-exec.rs",
    # The guard's `exec-guard` bus password, to the connection, for galata's
    # TWAP records (`Secret::expose`). Added 2026-12-13 with
    # `add-exec-twap-orders`.
    "crates/galata-exec/src/bin/galata-exec-guard.rs",
    # An address and the fingerprint key into the HMAC, never out of it
    # (`Secret::expose`). Added with the same change;
    # `check-no-address-in-names.sh` holds where an address may go.
    "crates/galata-datawatch/src/ledger/accounts.rs",
    # galata-exec on Derive: the wallet, into a signed request's header and
    # body, to the venue, and compared with the wallets the venue names for
    # the key (`Secret::expose`). Added 2026-12-09 with
    # `add-derive-algo-execution`.
    "crates/galata-exec/src/derive.rs",
    # Derive's start: the wallet parsed as the orders' owner, the exec key
    # into its order signer, and the bus password to the connection.
    "crates/galata-exec/src/derive_serve.rs",
}
# **This list holds three different `expose`s, and the check cannot tell them
# apart.** `Endpoint::expose` is the one rule 3 is about; `Secret::expose` and
# `galata_vault::SecretValue::expose` share the spelling and are a different
# type's accessor. A textual guard matching a method name matches all three,
# which is why an entry here carries a reason rather than only a path: the
# reason is what a reviewer checks, because the check itself cannot.
# A field name in an error message that would carry an endpoint.
ENDPOINT_FIELD = re.compile(r"\{\s*(url|rpc_url|rest_url|ws_url|uri|endpoint_url)\b")

problems = []
for path in sorted(root.glob("crates/**/*.rs")):
    relative = path.relative_to(root).as_posix()
    if "/examples/" in relative or "/tests/" in relative:
        continue
    text = path.read_text()
    shipped = shipped_only(text)

    # 1. No error message carries a URL.
    for match in re.finditer(r"#\[error\((.*?)\)\]", shipped, re.S):
        message = match.group(1)
        found = ENDPOINT_FIELD.search(message)
        if found:
            line = shipped[: match.start()].count("\n") + 1
            problems.append(
                f"{relative}:{line}: an error message interpolates {{{found.group(1)}}}. "
                f"A keyed provider carries its key in the URL PATH, so an error that "
                f"prints a URL prints the credential. Carry the endpoint's safe label."
            )

    # 2. A reqwest::Error is redacted where it is built.
    if "reqwest::Error" in shipped:
        if "without_url()" not in shipped:
            problems.append(
                f"{relative}: holds a reqwest::Error and never calls without_url(). "
                f"Its Display carries the whole URL, path and query."
            )
        # A struct literal for the variant that holds one, outside the
        # constructor that redacts.
        for match in re.finditer(r"(\w+)::Http\s*\{", shipped):
            line = shipped[: match.start()].count("\n") + 1
            context = shipped[match.start() : match.end() + 260]
            if "without_url()" not in context:
                problems.append(
                    f"{relative}:{line}: builds {match.group(1)}::Http as a struct literal "
                    f"without redacting. Use the constructor, so a leaking value never "
                    f"enters the type."
                )

    # 3. expose() only where something connects.
    if relative not in EXPOSE_ALLOWED and ".expose()" in shipped:
        line = shipped[: shipped.index(".expose()")].count("\n") + 1
        problems.append(
            f"{relative}:{line}: calls expose() outside the places that connect. "
            f"Display is the only other way out of an Endpoint, and it is the safe one."
        )

if problems:
    for p in problems:
        print(f"check-endpoint-reach: {p}", file=sys.stderr)
    sys.exit(1)
PY
