#!/usr/bin/env bash
# Build the benchmark client and stage it inside the Python package tree so
# the wheel build can include it as package data. Each wheel is platform
# specific, so exactly one binary is staged per build.
#
# Usage: tools/stage_bench_binary.sh [cargo-target]
# With no argument the host target is used (the manylinux container's native
# architecture).
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

TARGET="${1:-}"
if [[ -n "$TARGET" ]]; then
    cargo build --release -p bench-client --target "$TARGET"
    BIN_DIR="target/$TARGET/release"
else
    cargo build --release -p bench-client
    BIN_DIR="target/release"
fi

NAME="lite-server-bench"
if [[ -f "$BIN_DIR/$NAME.exe" ]]; then
    NAME="$NAME.exe"
fi

mkdir -p python/lite_server/bin
cp "$BIN_DIR/$NAME" "python/lite_server/bin/$NAME"
chmod 755 "python/lite_server/bin/$NAME" 2>/dev/null || true
echo "staged python/lite_server/bin/$NAME"
