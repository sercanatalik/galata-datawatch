#!/usr/bin/env bash
# Local engineering evidence only. Requires a populated Cargo cache, sibling
# checkouts for fixture comparison and nats-server for disposable brokers.
set -euo pipefail
cd "$(dirname "$0")/.."
command -v nats-server >/dev/null || { echo "Missing nats-server" >&2; exit 1; }
for fixture in ../galata-desk/crates/galata-desk-core/tests ../galata-mcp/tests ../galata-telegram/tests; do
    cmp crates/galata-markets/tests/order-reports.json "$fixture/order-reports.json"
done
packages=(-p galata-exec -p galata-algo -p galata-wire -p galata-exec-core -p galata-paper -p galata-markets -p galata-broker)
cargo test --offline --locked "${packages[@]}" --no-fail-fast --lib \
    --test recovery --test serve_live --test serve_shared_live \
    --test exec_shared_config --test exec_shared_e2e --test exec_shared_live \
    --test exec_grants_live --test algos_grants_live --test paper_grants_live \
    --test runner_real_live --test runner_live --test derive_renewal --test algos_live \
    --test run_live --test paper_e2e --test paper_live -- --test-threads=2
cargo clippy --offline --locked "${packages[@]}" --all-targets -- -D warnings
