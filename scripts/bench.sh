#!/usr/bin/env bash
# Runs the benchmarks and writes a timestamped report.
#
#   ./scripts/bench.sh                 # all benches, release
#   ./scripts/bench.sh timers          # one bench
#   ./scripts/bench.sh timers --quick  # fewer samples (see below)
#
# The report lands in target/bench-reports/<date>-<bench>.txt so two runs can be
# diffed. That beats eyeballing terminal output when checking for a regression.
#
# Note on variance: these benches run on whatever machine you have, with whatever
# else is running on it. Treat differences under ~10% as noise, and always
# compare runs taken back to back on an idle machine.

set -euo pipefail

cd "$(dirname "$0")/.."

if ! command -v cargo >/dev/null 2>&1; then
    export PATH="$HOME/.cargo/bin:$PATH"
fi

BENCH="${1:-all}"
QUICK="${2:-}"

mkdir -p target/bench-reports
STAMP="$(date -u +%Y%m%d-%H%M%S)"

run() {
    local name="$1"
    local report="target/bench-reports/${STAMP}-${name}.txt"
    printf '\n\033[1;34m==> bench %s\033[0m\n' "$name"
    {
        echo "# ember bench: $name"
        echo "# date:    $(date -u '+%Y-%m-%dT%H:%M:%SZ')"
        echo "# host:    $(uname -srm)"
        echo "# rustc:   $(rustc --version)"
        echo "# workers: ${EMBER_WORKERS:-auto}"
        echo
        # `--bench <name>` plus `--` keeps cargo from swallowing our argv.
        if [[ "$QUICK" == "--quick" ]]; then
            BENCH_QUICK=1 cargo bench --bench "$name" -- 2>&1
        else
            cargo bench --bench "$name" -- 2>&1
        fi
    } | tee "$report"
    printf 'report: %s\n' "$report"
}

if [[ "$BENCH" == "all" ]]; then
    for name in executor timers reactor; do
        run "$name"
    done
else
    run "$BENCH"
fi
