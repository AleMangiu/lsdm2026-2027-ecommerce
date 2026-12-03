#!/usr/bin/env bash
# The full plan of the guide (Step 5), in the order that loads each dataset only once per architecture.
# Run on ONE machine, with heavy applications closed.
set -euo pipefail
cd "$(dirname "$0")/.."
scripts/run_block.sh single  500k   # Block 1: C1, C2
scripts/run_block.sh sharded 500k   # Block 2: C1, C2
scripts/run_block.sh single  2m     # Block 3: C3, C4
scripts/run_block.sh sharded 2m     # Block 4: C3, C4
${PYTHON:-python} benchmark/plot_results.py
