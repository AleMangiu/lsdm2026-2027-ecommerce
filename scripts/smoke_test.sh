#!/usr/bin/env bash
# Milestone 2: integration test on the 10k mini-sample, both architectures, short runs,
# results written to results_smoke/ (does not touch the official results/).
set -euo pipefail
cd "$(dirname "$0")/.."
export DURATION=5 WARMUP=1 CLIENTS="4 8" REPEAT=1 RESULTS_DIR=results_smoke
scripts/run_block.sh single 10k
scripts/run_block.sh sharded 10k
${PYTHON:-python} benchmark/plot_results.py --results-dir results_smoke
