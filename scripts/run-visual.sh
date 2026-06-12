#!/usr/bin/env bash
# The full visual experience, one command:
#   1. starts the visualizer server   →  http://127.0.0.1:8080
#   2. starts a traced cluster REPL in the foreground
#
#   scripts/run-visual.sh          # Go cluster (default)
#   scripts/run-visual.sh rust     # Rust cluster
#
# Open the browser, then drive the cluster from either the REPL or the
# browser's own controls; every step appears in the timeline with the source
# line that executed it.
set -euo pipefail
cd "$(dirname "$0")/.."

LANG_CHOICE="${1:-go}"

(cd visualise/server && go build -o raftviz .)
./visualise/server/raftviz >/tmp/raftviz.log 2>&1 &
VIZ_PID=$!
trap 'kill $VIZ_PID 2>/dev/null || true' EXIT
sleep 0.5

echo "visualizer running at http://127.0.0.1:8080 (log: /tmp/raftviz.log)"
echo

case "$LANG_CHOICE" in
  go)
    (cd go && go build -o bin/ ./cmd/...)
    go/bin/raftctl repl --nodes 3 --data-dir ./data/go --trace-addr 127.0.0.1:22000
    ;;
  rust)
    (cd rust && cargo build --release)
    rust/target/release/ctl repl --nodes 3 --data-dir ./data/rust --trace-addr 127.0.0.1:22000
    ;;
  *)
    echo "usage: $0 [go|rust]" >&2
    exit 2
    ;;
esac
