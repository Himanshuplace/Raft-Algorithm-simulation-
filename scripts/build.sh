#!/usr/bin/env bash
# Build everything: Go binaries, Rust binaries, and the visualizer server.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "── building Go cluster (go/bin/raft-node, go/bin/raftctl) ──"
(cd go && go build -o bin/ ./cmd/...)

echo "── building visualizer server (visualise/server/raftviz) ──"
(cd visualise/server && go build -o raftviz .)

if [ -d rust ]; then
  echo "── building Rust cluster (rust/target/release/{node,ctl}) ──"
  (cd rust && cargo build --release)
fi

echo "done."
