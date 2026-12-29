#!/usr/bin/env bash
# Required verification entry for Fairliny.
set -euo pipefail
cd "$(dirname "$0")/.."

cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo clippy --locked --workspace --lib --bins --all-features -- -D warnings -D clippy::panic -D clippy::panic_in_result_fn -D clippy::let_underscore_must_use
cargo test --workspace --locked
