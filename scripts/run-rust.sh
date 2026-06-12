#!/usr/bin/env bash
# Launch the Rust cluster REPL (3 nodes on ports 31001-31003 — distinct from
# the Go cluster's 21001+, so both can run at the same time).
# Add tracing for the visualizer with: scripts/run-rust.sh --trace-addr 127.0.0.1:22000
set -euo pipefail
cd "$(dirname "$0")/.."
(cd rust && cargo build --release)
exec rust/target/release/ctl repl --nodes 3 --data-dir ./data/rust "$@"
