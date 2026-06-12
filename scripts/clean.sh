#!/usr/bin/env bash
# Safety net: remove runtime data and kill any stray node processes.
# (Normally unnecessary — the orchestrators kill their children on exit and
# Go children carry PDEATHSIG — but crashes happen; this resets the world.)
set -uo pipefail
cd "$(dirname "$0")/.."

pkill -f 'raft-node --id' 2>/dev/null && echo "killed stray Go nodes"
pkill -f 'node --id n'    2>/dev/null && echo "killed stray Rust nodes"
pkill -f 'raftviz'        2>/dev/null && echo "killed visualizer"

rm -rf ./data /tmp/raft-test-go /tmp/raft-test-rust
echo "data directories removed."
