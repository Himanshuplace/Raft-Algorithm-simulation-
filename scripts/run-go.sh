#!/usr/bin/env bash
# Launch the Go cluster REPL (3 nodes on ports 21001-21003).
# Add tracing for the visualizer with: scripts/run-go.sh --trace-addr 127.0.0.1:22000
set -euo pipefail
cd "$(dirname "$0")/.."
(cd go && go build -o bin/ ./cmd/...)
exec go/bin/raftctl repl --nodes 3 --data-dir ./data/go "$@"
