#!/usr/bin/env bash
# Download the raw files and build the two Parquet samples (500k and 2M) used by BOTH architectures.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PYTHON:-python}
scripts/download_data.sh
for s in ${SCALES:-10k 500k 2m}; do $PY spark/etl_load.py prepare --scale "$s"; done
