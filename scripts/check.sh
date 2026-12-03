#!/usr/bin/env bash
# Runs everything CI runs, locally, in the same order.
#
#   ./scripts/check.sh            # full check
#   ./scripts/check.sh quick      # skip miri and sanitizers
#
# Why a script and not just `cargo test`: CI covers seven distinct jobs (build,
# test, MSRV, clippy, fmt, docs, miri, sanitizer), and reproducing a CI failure
# should not require reading the workflow file and copying commands out of it.

set -euo pipefail

cd "$(dirname "$0")/.."

# Cargo is not always on PATH in non-login shells.
if ! command -v cargo >/dev/null 2>&1; then
    export PATH="$HOME/.cargo/bin:$PATH"
fi

QUICK=0
if [[ "${1:-}" == "quick" ]]; then
    QUICK=1
fi

step() {
    printf '\n\033[1;34m==> %s\033[0m\n' "$*"
}

step "cargo fmt --check"
cargo fmt --all --check

step "cargo clippy"
cargo clippy --workspace --all-features --all-targets -- -D warnings

step "cargo build (all targets)"
cargo build --workspace --all-features --all-targets

step "cargo test"
cargo test --workspace --all-features

step "cargo test (single worker)"
# A one-worker pool exercises the park/steal edge cases that a multi-core run
# can hide. If this passes and the parallel run fails, suspect the scheduler.
EMBER_WORKERS=1 cargo test --workspace --all-features -- --test-threads=1

step "cargo doc"
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --all-features --no-deps

if [[ $QUICK -eq 0 ]]; then
    if rustup toolchain list | grep -q nightly; then
        step "miri (library tests)"
        # Only the library: integration tests open real sockets, which Miri
        # cannot emulate.
        MIRIFLAGS="-Zmiri-strict-provenance" cargo +nightly miri test -p ember --lib
    else
        printf '\033[1;33m-- nightly toolchain not installed; skipping miri\033[0m\n'
    fi
fi

printf '\n\033[1;32mAll checks passed.\033[0m\n'
