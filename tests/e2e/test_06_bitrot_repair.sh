#!/usr/bin/env bash
set -euo pipefail
# Test 06: Bit-rot / checksum repair & rebalance/decom integration tests (Rust).

REPO_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$REPO_DIR"
cargo test --release -j 2 --lib
cargo test --release -j 2 --test integration rebalance
echo "PASS: Rust lib + rebalance/compaction integration tests OK"
