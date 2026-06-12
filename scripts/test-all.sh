#!/usr/bin/env bash
# The full verification suite: unit tests (deterministic, fake transport)
# plus all twelve end-to-end scenarios (six per language) on real processes.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "════ Go unit tests (-race) ════"
(cd go && go test ./raft/ -race -count=1 -timeout 300s)

echo "════ Go scenarios (real processes) ════"
(cd go && go build -o bin/ ./cmd/...)
go/bin/raftctl scenario all --data-dir /tmp/raft-test-go

if [ -d rust ]; then
  echo "════ Rust unit tests ════"
  (cd rust && cargo test --release)

  echo "════ Rust scenarios (real processes) ════"
  (cd rust && cargo build --release)
  rust/target/release/ctl scenario all --data-dir /tmp/raft-test-rust
fi

echo
echo "ALL TESTS AND SCENARIOS PASSED"
