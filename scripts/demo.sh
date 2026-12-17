#!/usr/bin/env bash
# Exam demo: the WHOLE pipeline on the 10k mini-sample, both architectures, then the real query answers.
#   1. Spark ETL prepare: raw JSONL.gz -> cleaning -> stratified 10k sample -> Parquet
#   2. block single 10k : containers, init + indexes, Spark bulk load, explain, Q1-Q3/W1, Spark analytics, Q3-full
#   3. block sharded 10k: the same on the 3-shard cluster (+ shard key, balanced chunks)
#   4. figures + summary.md
#   5. real answers of Q1, Q2, Q3, Spark analytics and correctness check (benchmark/show_results.py)
# Results go to results_demo/ (the official results/ are never touched).
#
# Usage:              scripts/demo.sh 2>&1 | tee demo_log.txt
# Parquet already there and little time:  SKIP_PREPARE=1 scripts/demo.sh 2>&1 | tee demo_log.txt
set -euo pipefail
cd "$(dirname "$0")/.."
PY=${PYTHON:-python}
export DURATION=${DURATION:-5} WARMUP=${WARMUP:-1} CLIENTS=${CLIENTS:-"4 8"} REPEAT=${REPEAT:-1}
export RESULTS_DIR=${RESULTS_DIR:-results_demo}
if [ "$RESULTS_DIR" = results ]; then echo "refusing to overwrite the official results/"; exit 1; fi
rm -rf "$RESULTS_DIR"; mkdir -p "$RESULTS_DIR"

SECONDS=0
step() { echo; echo "################ [$(date +%H:%M:%S) | +${SECONDS}s] $*"; }

if [ "${SKIP_PREPARE:-0}" = 1 ]; then
  step "1/5 ETL prepare SKIPPED: using the existing Parquet in data/prepared/10k"
else
  step "1/5 Spark ETL prepare: raw JSONL.gz -> clean -> stratified 10k sample -> Parquet"
  $PY spark/etl_load.py prepare --scale 10k
fi

step "2/5 SINGLE NODE: init, Spark bulk load, benchmark, Spark analytics, Q3-full"
scripts/run_block.sh single 10k

step "3/5 SHARDED CLUSTER: init + sharding, Spark bulk load, benchmark, Spark analytics, Q3-full"
scripts/run_block.sh sharded 10k

step "4/5 figures and summary.md"
$PY benchmark/plot_results.py --results-dir "$RESULTS_DIR"

step "5/5 REAL QUERY ANSWERS on the sharded cluster"
$PY benchmark/show_results.py --arch sharded --scale 10k --results-dir "$RESULTS_DIR"

step "DEMO PIPELINE DONE in ${SECONDS}s - results in $RESULTS_DIR/ (summary.md, figures/)"
