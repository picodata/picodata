#!/bin/bash

set -euo pipefail

: "${CARGO_TARGET_DIR:?CARGO_TARGET_DIR must be set}"

cargo build --locked --timings
cp "$CARGO_TARGET_DIR/cargo-timings/cargo-timing.html" cargo-timing-without-webui.html
cargo build --features webui --locked --timings
cp "$CARGO_TARGET_DIR/cargo-timings/cargo-timing.html" cargo-timing-with-webui.html
cp "$CARGO_TARGET_DIR/debug/picodata" picodata
# There are no Rust tests for `webui` feature.
# It will be checked during integration tests.
cargo test --locked

cargo fmt -- -v --check
cargo clippy --version
cargo clippy --features "load_test webui error_injection" -- --deny clippy::all --no-deps
