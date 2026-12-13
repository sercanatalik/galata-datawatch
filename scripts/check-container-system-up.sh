#!/usr/bin/env bash
#
# container-system-up.sh starts a stopped container system, and nothing else
# (unattended-restart, design D4).
#
# Against a stub of Apple's `container`: a system that is running is left
# alone and the pass says nothing; a stopped one is started once, with
# --disable-kernel-install (a launchd job cannot answer the kernel prompt),
# and said to be up only if it then is; a start that fails is reported and
# fails the pass; --check starts nothing. And the installer runs it as the
# `container-system` service every five minutes, from the watch template.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT

# The stub: running while $CS_STUB_DIR/running exists. `system start` is
# recorded with its arguments, and makes it running when start-works exists.
cat > "$T/container" <<'STUB'
#!/usr/bin/env bash
dir="$CS_STUB_DIR"
case "${1:-} ${2:-}" in
    "system status") [[ -f "$dir/running" ]] ;;
    "system start")
        printf '%s\n' "$*" >> "$dir/starts"
        [[ -f "$dir/start-works" ]] || { echo "stub: will not start" >&2; exit 1; }
        touch "$dir/running" ;;
    *) exit 0 ;;
esac
STUB
chmod 755 "$T/container"

pass() {  # pass [--check]: output in $T/out, its exit status the function's
    env GALATA_CONTAINER_BIN="$T/container" CS_STUB_DIR="$T" \
        "$ROOT/scripts/container-system-up.sh" "$@" > "$T/out" 2>&1
}
starts() { [[ -f "$T/starts" ]] && wc -l < "$T/starts" | tr -d ' ' || echo 0; }
fresh() { rm -f "$T/running" "$T/start-works" "$T/starts"; }

problems=()

# Running: left alone, and silent, so the log holds only the starts.
fresh
touch "$T/running"
pass || problems+=("a running system failed the pass")
[[ "$(starts)" == 0 ]] || problems+=("a running system was started")
[[ ! -s "$T/out" ]] || problems+=("a pass that found the system running said: $(head -1 "$T/out")")

# Stopped, and the start works: started once, without the kernel prompt.
fresh
touch "$T/start-works"
pass || problems+=("a stopped system that came up failed the pass: $(cat "$T/out")")
[[ "$(starts)" == 1 ]] || problems+=("a stopped system was started $(starts) times, not once")
grep -q -- '--disable-kernel-install' "$T/starts" 2>/dev/null \
    || problems+=("the start did not pass --disable-kernel-install: a launchd job cannot answer the kernel prompt")
grep -q 'is up' "$T/out" || problems+=("a system that came up was not said to be up")

# Stopped, and the start fails: reported, and the pass fails.
fresh
if pass; then problems+=("a start that failed passed"); fi
grep -q 'REFUSED' "$T/out" || problems+=("a start that failed was not reported")
if grep -q 'is up' "$T/out"; then problems+=("a system that did not start was said to be up"); fi

# --check starts nothing, in either state.
fresh
touch "$T/start-works"
pass --check || problems+=("--check failed on a stopped system")
grep -q '^ready: ' "$T/out" || problems+=("--check did not say ready")
[[ "$(starts)" == 0 ]] || problems+=("--check started the system")

# No container tool: refused by name.
if env GALATA_CONTAINER_BIN="$T/absent" "$ROOT/scripts/container-system-up.sh" > "$T/out" 2>&1; then
    problems+=("a missing container tool passed")
fi
grep -q 'no `container` at' "$T/out" || problems+=("a missing container tool was not named")

# The installer: the service by its name, every five minutes, from the watch
# template, with no container of its own.
installer="$ROOT/scripts/install-services.sh"
grep -q '^CONTAINER_SYSTEM_EVERY=300$' "$installer" \
    || problems+=("the installer does not run the container-system watch every 300 s")
grep -q 'container-system) echo container-system-up.sh' "$installer" \
    || problems+=("the installer does not map container-system to its script")
grep -q 'container-system|console-lock|boot-report) service=' "$installer" \
    || problems+=("the installer does not know the container-system service")
grep -q 'com.galata.container-system|' "$installer" \
    || problems+=("--status does not count com.galata.container-system as managed")

if (( ${#problems[@]} )); then
    printf 'check-container-system-up.sh: %s\n' "${problems[@]}" >&2
    exit 1
fi
echo "check-container-system-up.sh: ok — a stopped container system is started once without the kernel prompt, a running one is left alone in silence, a failed start is reported, and the installer runs it every five minutes"
