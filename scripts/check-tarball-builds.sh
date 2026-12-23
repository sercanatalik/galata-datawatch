#!/usr/bin/env bash
#
# EVERY PUBLISHABLE CRATE BUILDS FROM WHAT IT WOULD SHIP.
#
# `check-package.sh` answers *what would the tarball contain*. This answers the
# other half: *does that tarball compile* — against its siblings' TARBALLS,
# not against the path dependencies this workspace supplies.
#
# The distinction is the whole reason this exists. Inside a workspace cargo
# prefers the path dependency, so a crate can compile perfectly here while
# using a sibling change its own manifest does not require. It publishes, and
# the first person to find out is a stranger who ran `cargo add`. A crates.io
# version is permanent by then.
#
# `cargo package --workspace` builds a temporary registry under
# `target/package`, publishes each crate into it, unpacks every tarball and
# compiles each one against the PACKAGED versions of the rest. Until that
# existed, two of this workspace's four crates could not be verified before
# publishing at all, and check-package.sh's header said so.
#
# **This passed today**, which was the moment to hold it: a guard added while
# it is green is a guard that was never a bug report. It also passed for a
# reason it did not have — see the cache note below, found 2026-09-23 when it
# failed on source that was no longer in the tree.
#
# `cargo package` has no feature flags — verification builds DEFAULT FEATURES
# and there is no way to ask it for another set. So the configurations anybody
# else actually takes are built separately, from the same unpacked tarballs:
#
#   --no-default-features        the shape galata-markets and galata-margin
#                                start from (`default-features = false`, then
#                                their own features). First added for
#                                galata-tower, since retired; it had never
#                                been compiled from a tarball at all.
#   --features <venue>           the line this crate's README tells a reader to
#                                type: `cargo add galata-datawatch --features
#                                rh-chain`.
#
# **What that adds over `check-feature-matrix.sh`, precisely.** The matrix
# builds fourteen combinations in the WORKSPACE, against path dependencies: it
# proves the CODE compiles. This proves the PACKAGE does. The difference is the
# manifest, which cargo rewrites when it packages — path dependencies stripped,
# features kept. What it catches is a feature that resolves through the
# workspace and not through a registry.
#
# WHAT IT STILL DOES NOT CHECK, and the previous header overstated: *which
# files ship* cannot vary by feature in this tree. Every publishable crate's
# `include` is `/src/**`, and there is no `include_str!` or `include_bytes!`
# anywhere — both greped for, 2026-09-23 — so no file is reachable under one
# feature and absent under another. A guard a reader could take for more than
# it is would be worse than none.
#
# `--allow-dirty` because the gate runs mid-change. A packaging check that
# refused uncommitted work would be unavailable during exactly the edit that
# breaks packaging; it checks what is on disk, which is what is about to be
# committed.
#
# Measured on this workspace: about 19s warm, about 95s on a cold tree.
#
# Usage: check-tarball-builds.sh [check|plant|key] [root]
#
# `key` prints the content key and exits. It exists so that WHAT THE KEY
# REACTS TO can be tested in milliseconds instead of by waiting out a
# two-minute run per case — which is the difference between a cache whose
# discrimination was checked and one whose author believed in it.

set -euo pipefail

VERB=check
if [[ $# -gt 0 ]]; then
    case "$1" in check|plant|key|purge) VERB="$1"; shift ;; esac
fi
ROOT="${1:-$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)}"
PLANT="$ROOT/crates/galata-broker/Cargo.toml"

if [[ ! -f "$ROOT/Cargo.toml" ]]; then
    echo "$(basename "$0"): $ROOT is not a workspace — refusing to scan nothing and call it ok" >&2
    exit 2
fi

if [[ "$VERB" == plant ]]; then
    # **The exact failure this guard is for, and only this guard.** Narrowing
    # `include` from `/src/**` to the one file `include` is usually checked
    # for leaves a crate that compiles perfectly in the workspace — every
    # source file is on disk — and cannot compile from its tarball, where six
    # of its seven modules are simply absent.
    #
    # check-package.sh cannot see it: its whitelist rule asks whether the
    # licence, the README and SOME source ship, and they all do. Only building
    # the tarball finds it, which is the point.
    python3 - "$PLANT" <<'PLANTPY'
import sys, pathlib
path = pathlib.Path(sys.argv[1])
text = path.read_text()
marker = 'include = ["/src/**", "/Cargo.toml", "/README.md", "/LICENSE-MIT"]'
assert marker in text, "the plant's target moved — the PLANT is wrong, not the guard"
replacement = 'include = ["/src/lib.rs", "/Cargo.toml", "/README.md", "/LICENSE-MIT"]'
path.write_text(text.replace(marker, replacement, 1))
PLANTPY
    echo "planted in $PLANT" >&2
    exit 0
fi

cd "$ROOT"

# **THIS GUARD WAS VERIFYING SOURCE THAT NO LONGER EXISTED.**
#
# Cargo identifies a registry crate by name and version, and every crate here
# is 0.1.0 and stays 0.1.0. Two caches key on that pair and neither notices
# when the content behind it changes:
#
#   1. the EXTRACTED SOURCE, `$CARGO_HOME/registry/src/<hash>/<name>-<ver>/`,
#      reused whenever the directory already exists;
#   2. the COMPILED ARTIFACT in the target directory. Cargo normalises an
#      extracted registry file's mtime to a fixed date — Jul 24 2006, which is
#      what `ls` shows — so the fingerprint is identical for old and new
#      content and the cached `.rlib` is reused. This one survives deleting
#      the first.
#
# Observed 2026-09-23. A variant added to `galata-datawatch` was in the
# freshly built tarball, in the freshly extracted source, AND STILL the
# dependent crate compiled against a stale rlib and failed on code that was
# nowhere in the tree. `--verbose` named it:
# `--extern galata_datawatch=target/debug/deps/libgalata_datawatch-*.rlib`.
#
# **The direction that matters is the other one.** A sibling change that
# BREAKS a dependent would have been verified against last week's artifact and
# reported green — which is precisely the failure this guard exists to catch,
# so it was a guard that could not have caught it.
#
# Both caches are purged for THIS WORKSPACE's own crates, and only those: they
# are unpublished, nothing else can supply them, and the very command below
# reproduces them. The names come from cargo rather than a list here that would
# go stale.
# The version a member carries, asked of cargo rather than written here — this
# tree's crates are all 0.1.0 and a literal would be right until the day it
# silently was not.
version_of() {
    local want="$1" spec
    for spec in $members; do
        [[ "${spec%-*}" == "$want" ]] && { echo "${spec##*-}"; return 0; }
    done
    return 1
}

# **A member that takes a dependency from git cannot be packaged at all**:
# `cargo package` drops the git source and asks crates.io for the crate, which
# is not there. Such a member is unpublished by construction — `cargo publish`
# refuses it for the same reason — so there is no tarball of it to check, and
# it is left out of the packaging, by name and said. galata-signals is one: it
# links galata-quant by tag (add-galata-quant). Found from cargo's metadata, so
# a second such member is left out the day it appears, not the day this list
# is edited.
# A crate with a git dependency cannot be packaged, and neither can one that
# depends, by path, on such a crate: galata-paper takes galata-book, which
# links galata-quant by tag (consolidate-valuation). Both are skipped.
unpackaged='import json, sys
pkgs = {p["name"]: p for p in json.load(sys.stdin)["packages"]}
skip = {n for n, p in pkgs.items()
        if any((d.get("source") or "").startswith("git+") for d in p["dependencies"])}
grown = True
while grown:
    grown = False
    for n, p in pkgs.items():
        if n not in skip and any(d.get("path") and d["name"] in skip for d in p["dependencies"]):
            skip.add(n)
            grown = True
want = sys.argv[1]
for n, p in pkgs.items():
    if want == "skipped" and n in skip:
        print(n)
    if want == "members" and n not in skip:
        print(n + "-" + p["version"])'
git_sourced=$(cargo metadata --no-deps --format-version 1 | python3 -c "$unpackaged" skipped)
members=$(cargo metadata --no-deps --format-version 1 | python3 -c "$unpackaged" members)
excluded=()
for name in $git_sourced; do excluded+=(--exclude "$name"); done
if [[ -z "$members" ]]; then
    echo "$(basename "$0"): cargo metadata named no workspace member — refusing to skip the purge and call the result a check" >&2
    exit 2
fi

target=$(cargo metadata --no-deps --format-version 1 | python3 -c 'import json, sys
print(json.load(sys.stdin)["target_directory"])')

# **The purge is its own verb**, because another checkout that packages this
# workspace needs it too: galata-tower's `check-against-tarballs.sh` (the
# tower is since retired) did so without it, and cargo treats a
# registry-sourced crate as immutable, so verifying galata-datawatch reused a
# galata-segments 0.1.0 compiled from an EARLIER source at the same version,
# and failed on functions the current source has. One purge, callable from
# outside, rather than a copy that drifts from this one.
purge() {
    for spec in $members; do
        name="${spec%-*}"
        underscored="${name//-/_}"
        for dir in "${CARGO_HOME:-$HOME/.cargo}"/registry/src/*/"$spec"; do
            [[ -d "$dir" ]] && rm -rf "$dir"
        done
        # The compiled halves, and the fingerprints that would let cargo skip
        # rebuilding them.
        rm -f "$target"/debug/deps/lib"$underscored"-*.rlib \
              "$target"/debug/deps/lib"$underscored"-*.rmeta 2>/dev/null || true
        rm -rf "$target"/debug/.fingerprint/"$name"-* 2>/dev/null || true
    done
}

if [[ "$VERB" == purge ]]; then
    purge
    exit 0
fi

# **THE PURGE BELOW IS ONLY WORTH PAYING WHEN SOMETHING MOVED.**
#
# Purging is correct and stays, and this sits BEFORE it: a skip that ran after
# the purge would have emptied the caches and then declined to refill them,
# leaving the next run to pay for this one. What is not worth repeating is
# re-deriving the
# same verdict about the same bytes: measured 2026-09-23, `cargo package
# --workspace` warm is 22s and this guard with the purge is 2m17s, in a gate
# that takes 9m07s.
#
# So a key is computed over everything that could change the answer, and a run
# that PASSES records it. Four of the inputs ship nothing and are here anyway,
# each for a reason:
#
#   the workspace root Cargo.toml   `[workspace.dependencies]` is what cargo
#                                   inlines into the rewritten manifest, and it
#                                   appears in no member's file list
#   Cargo.lock                      a dependency version changes what compiles
#   rustc -V, cargo -V              a toolchain change is exactly when a
#                                   package that built last week stops
#   THIS SCRIPT                     so editing the check re-runs the check. The
#                                   change before this one added three
#                                   configurations here; under a key without
#                                   the script they would never have run.
#
# `cargo package --list` is what says which files ship — asked of cargo rather
# than guessed from the `include` globs — and costs 0.32s for all five members.
#
# **A skip is printed, never silent.** A cache that prints the same `ok` as a
# real run is how a guard becomes a lie.
key_now() {
    {
        rustc -V
        cargo -V
        cat "$ROOT/Cargo.toml" "$ROOT/Cargo.lock" "${BASH_SOURCE[0]}"
        for spec in $members; do
            name="${spec%-*}"
            echo "== $name"
            # The list itself, so an added or removed file moves the key even
            # if every surviving file is byte-identical.
            files=$(cargo package --list --allow-dirty -p "$name" 2>/dev/null)
            echo "$files"
            while IFS= read -r rel; do
                # Cargo synthesises a few entries (Cargo.toml.orig, .cargo_vcs_info.json)
                # that have no file on disk; the real ones are hashed.
                [[ -f "$ROOT/crates/$name/$rel" ]] && cat "$ROOT/crates/$name/$rel"
            done <<< "$files"
        done
    } 2>/dev/null | shasum -a 256 | cut -d' ' -f1
}

KEY_FILE="$target/.tarball-check-verified"
key=$(key_now)

if [[ "$VERB" == key ]]; then
    echo "$key"
    exit 0
fi

if [[ -z "${GALATA_TARBALL_FORCE:-}" && -f "$KEY_FILE" && "$(cat "$KEY_FILE")" == "$key" ]]; then
    echo "tarball builds: ok, carried from the last run that passed — nothing that ships, no manifest, no lockfile, no toolchain and not this script has changed since (key ${key:0:12}). GALATA_TARBALL_FORCE=1 to verify anyway"
    exit 0
fi

purge


if [[ -n "$git_sourced" ]]; then
    echo "tarball builds: not packaged, a git dependency (theirs, or a workspace crate's they take) makes them unpublishable: $(echo $git_sourced)"
fi
# Cargo omits publish=false crates from its temporary index. Supply the
# executor with a fresh copy of the packaged private core. The full run
# below still verifies both archives and all the other workspace packages.
core="galata-exec-core-$(version_of galata-exec-core)"
mkdir -p "$target"
stage=$(mktemp -d "$target/core-package.XXXXXXXX")
# Resolve again without the temporary patch so its unused entry does not
# persist in the workspace lockfile, even if the packaging check fails.
cleanup_core() {
    rm -rf "$stage"
    cargo tree --offline --depth 0 >/dev/null
}
trap cleanup_core EXIT
cargo package -q -p galata-wire -p galata-exec-core --allow-dirty --no-verify
tar -xzf "$target/package/$core.crate" -C "$stage"
if ! output=$(cargo package --color never --workspace "${excluded[@]}" --allow-dirty \
    --config "patch.crates-io.galata-exec-core.path='$stage/$core'" 2>&1); then
    echo "tarball builds: a crate does not build from what it would ship" >&2
    # The compiler's own words, and the crate it was compiling. A guard that
    # reported only "packaging failed" would send somebody to run the command
    # themselves to find out what this already knows.
    echo "$output" | grep -E "^(error|   Verifying|error\[)" | head -12 >&2
    exit 1
fi

cleanup_core
trap - EXIT

built=$(echo "$output" | grep -cE "^   Verifying " || true)

# **Patched to the PACKAGED directories, never to the workspace.**
#
# `cargo package` leaves each crate unpacked beside its tarball, so a `patch`
# pointing there compiles the SHIPPED files with whatever features are asked
# for. The obvious alternative was tried first and is wrong:
# `source.crates-io.replace-with` aimed at `tmp-registry` replaces crates.io
# ENTIRELY, so `arrow` is not found either. A patch redirects only the crates
# under test and leaves third-party resolution alone.
patches=()
for spec in $members; do
    dir="$target/package/$spec"
    [[ -d "$dir" ]] || continue
    patches+=(--config "patch.crates-io.${spec%-*}.path='$dir'")
done

# The configurations somebody else takes. `under` is the crate being built;
# the rest are patched in around it.
shapes=(
    "galata-datawatch|--no-default-features|the shape galata-markets and galata-margin start from"
    "galata-datawatch|--no-default-features --features hyperliquid|cargo add --features hyperliquid"
    "galata-datawatch|--no-default-features --features rh-chain|cargo add --features rh-chain, the README's own line"
)

for shape in "${shapes[@]}"; do
    IFS='|' read -r crate flags why <<< "$shape"
    manifest="$target/package/$crate-$(version_of "$crate")/Cargo.toml"
    if [[ ! -f "$manifest" ]]; then
        echo "tarball builds: $crate was not unpacked — the packaging step changed shape" >&2
        exit 2
    fi
    # shellcheck disable=SC2086
    if ! shaped=$(cargo check --manifest-path "$manifest" $flags "${patches[@]}" 2>&1); then
        echo "tarball builds: what ships does not build as \`$flags\` — $why" >&2
        echo "$shaped" | grep -E "^(error|error\[)" | head -8 >&2
        exit 1
    fi
done

# **Only now**, and only here: a failure above exits without writing, so a red
# guard stays red until the thing is fixed rather than until somebody re-runs
# it. Recomputed rather than reused, because the shapes above compile from the
# unpacked tarballs and nothing here should record a key for a tree it did not
# just verify.
mkdir -p "$(dirname "$KEY_FILE")"
key_now > "$KEY_FILE"

echo "tarball builds: ok. $built crate(s) compiled from their tarballs with default features, and ${#shapes[@]} configuration(s) a stranger takes — no-default-features (galata-markets' and galata-margin's) and the venue features the README advertises — built from the same unpacked sources"
