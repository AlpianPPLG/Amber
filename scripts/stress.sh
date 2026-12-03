#!/usr/bin/env bash
# Reproduces the load test at increasing concurrency, to catch the class of bug
# that only appears under pressure (lost wake-ups, interest mix-ups on re-arm).
#
#   ./scripts/stress.sh              # 1..128 connections
#   ./scripts/stress.sh 200 2000     # up to 200 connections, 2000 msgs each
#
# Each run gets a hard timeout. A hang is a failure, and a timeout prints the
# tail of the partial output so the hang can be diagnosed without re-running.

set -uo pipefail

cd "$(dirname "$0")/.."

if ! command -v cargo >/dev/null 2>&1; then
    export PATH="$HOME/.cargo/bin:$PATH"
fi

MAX_CONN="${1:-128}"
MSGS="${2:-500}"
FAILED=0

echo "building release binaries once"
cargo build --release -q -p ember --example load-test || exit 1

echo "stress: 1..$MAX_CONN connections, $MSGS messages each"
for conn in 1 2 4 8 16 32 64 96 128; do
    [[ "$conn" -gt "$MAX_CONN" ]] && break

    printf '  %4d connections ... ' "$conn"
    out="$(timeout 60 ./target/release/examples/load-test "$conn" "$MSGS" 2>&1)"
    rc=$?

    if [[ $rc -eq 124 ]]; then
        printf '\033[1;31mTIMEOUT\033[0m\n'
        echo "$out" | tail -5 | sed 's/^/      /'
        FAILED=1
    elif [[ $rc -ne 0 ]]; then
        printf '\033[1;31mFAILED (rc=%d)\033[0m\n' "$rc"
        echo "$out" | tail -5 | sed 's/^/      /'
        FAILED=1
    elif grep -q "STUCK" <<<"$out"; then
        printf '\033[1;31mSTUCK\033[0m\n'
        echo "$out" | grep -A4 STUCK | head -8 | sed 's/^/      /'
        FAILED=1
    else
        summary="$(grep -E 'roundtrips' <<<"$out" | tail -1)"
        printf '\033[1;32mok\033[0m  %s\n' "${summary:-no summary}"
    fi
done

if [[ $FAILED -ne 0 ]]; then
    printf '\n\033[1;31mstress test failed\033[0m\n'
    exit 1
fi
printf '\n\033[1;32mstress test passed\033[0m\n'
