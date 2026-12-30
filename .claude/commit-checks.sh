#!/bin/bash
# The gate every commit passes: formatting, clippy without a warning, and the tests, which run
# against a stand-in for Telegram. It does not build the container image or contact Telegram.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

echo "==> cargo fmt --check"
cargo fmt --check

echo "==> cargo clippy --all-targets (a warning fails the build)"
cargo clippy --all-targets --locked -- -D warnings

echo "==> cargo test"
cargo test --locked

echo "All checks passed."
