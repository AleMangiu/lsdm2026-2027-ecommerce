#!/usr/bin/env bash
# One block of the experimental plan (guide, Step 5), on ONE architecture and ONE scale:
#   start containers -> (re)create DB, sharding and indexes -> Spark bulk load
#   -> [sharded: wait for balanced chunks, stop balancer, sh.status]
#   -> C1/C3 (20 clients) -> W1 cleanup -> C2/C4 (80 clients) -> Spark batch_analytics -> Q3-full
#
# Usage: scripts/run_block.sh single|sharded 500k|2m|10k
# Env overrides: DURATION (60) WARMUP (5) CLIENTS ("20 80") REPEAT (3) RESULTS_DIR (results)
set -euo pipefail
ARCH=${1:?single|sharded}; SCALE=${2:?500k|2m|10k}
DURATION=${DURATION:-60}; WARMUP=${WARMUP:-5}; CLIENTS=${CLIENTS:-"20 80"}; REPEAT=${REPEAT:-3}
RESULTS_DIR=${RESULTS_DIR:-results}
cd "$(dirname "$0")/.."
PY=${PYTHON:-python}

if [ "$ARCH" = single ]; then NODE=mongo-single; SCRIPT=init-single.js; OTHER=sharded
else NODE=configsvr; SCRIPT=init-sharded.js; OTHER=single; fi
C="docker compose -f docker/docker-compose.$ARCH.yml"

echo "### [$ARCH $SCALE] stopping the other architecture (never run both at once)"
docker compose -f docker/docker-compose.$OTHER.yml stop >/dev/null 2>&1 || true

echo "### [$ARCH $SCALE] containers up"
$C up -d
until $C exec -T $NODE mongosh --nodb --quiet --eval '1' >/dev/null 2>&1; do sleep 2; done

echo "### [$ARCH $SCALE] drop DB + init replica sets/sharding/indexes"
$C exec -T -e RESET=1 $NODE mongosh --nodb --quiet /scripts/$SCRIPT

echo "### [$ARCH $SCALE] Spark bulk load"
$PY spark/etl_load.py load --arch "$ARCH" --scale "$SCALE" --results-dir "$RESULTS_DIR"

EXTRA=""
if [ "$ARCH" = sharded ]; then
  echo "### [$ARCH $SCALE] waiting for balanced chunks, then stopping the balancer"
  $C exec -T mongos mongosh --quiet /scripts/settle-balancer.js
  $C exec -T mongos mongosh --quiet --eval 'sh.status()' > "$RESULTS_DIR/sh_status_$SCALE.txt" || true
  EXTRA="--status"
fi

echo "### [$ARCH $SCALE] benchmark matrix (clients: $CLIENTS)"
$PY benchmark/benchmark.py --arch "$ARCH" --scale "$SCALE" --clients $CLIENTS --duration "$DURATION" \
    --warmup "$WARMUP" --explain --docker-stats $EXTRA --results-dir "$RESULTS_DIR"

echo "### [$ARCH $SCALE] Spark batch analytics"
$PY spark/batch_analytics.py --arch "$ARCH" --scale "$SCALE" --repeat "$REPEAT" --results-dir "$RESULTS_DIR"

echo "### [$ARCH $SCALE] native Q3-full pipelines (\$lookup)"
$PY benchmark/benchmark.py --arch "$ARCH" --scale "$SCALE" --skip-matrix --q3-full "$REPEAT" \
    --results-dir "$RESULTS_DIR"

docker stats --no-stream > "$RESULTS_DIR/docker_stats_end_${ARCH}_${SCALE}.txt" || true
echo "### [$ARCH $SCALE] done"
