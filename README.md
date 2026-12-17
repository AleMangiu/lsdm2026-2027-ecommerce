# Distributed E-Commerce Catalog & Reviews — MongoDB sharding vs single node

Large-Scale Data Management (Prof.ssa A. Poggi, Sapienza, A.Y. 2026–2027) — **Template C**
(Distributed Data Storage and Querying): NoSQL data management + batch processing with Apache Spark.

A reproducible, containerised prototype that stores, queries and analyses a large e-commerce catalogue with
user reviews (Amazon Reviews 2023: `All_Beauty`, `Appliances`, `Amazon_Fashion`), and **measures** what
horizontal scale-out (a MongoDB sharded cluster with 3 shards) changes with respect to a well-configured
single node that has the same resources as one shard.

- **Volume**: 500k and 2M reviews, read and written concurrently by 20 or 80 clients.
- **Variety**: the three categories have completely different `details` attributes (ingredients vs voltage vs
  sizes/materials); the document model stores them as a heterogeneous sub-document, with no fixed schema and no empty columns.

---

## 1. Architecture

```
[1] JSONL.gz (3 categories, reviews + meta)
      │
[2] Spark job 1  spark/etl_load.py
      prepare: cleaning, typing, deterministic stratified sample (500k / 2M) -> Parquet
      load:    parallel bulk load with mongo-spark-connector (timed)
      │
      ├────────────────────────────┐
[3a] Single node (baseline)      [3b] Sharded cluster
     1 mongod, 1 vCPU, 1 GB           mongos + config RS + 3 shards (1 vCPU / 1 GB each)
     same indexes                     reviews sharded on { parent_asin: "hashed" }
      └──────────────┬─────────────┘
[4] benchmark/benchmark.py — 2x2 matrix (500k/2M x 20/80 clients): Q1, Q2, Q3, W1
      latency avg/p50/p95/p99, throughput, explain('executionStats'), shard distribution, docker stats
      │
[5] Spark job 2  spark/batch_analytics.py  vs  native $lookup pipelines (Q3-full)
      │
[6] benchmark/plot_results.py -> 4 figures + summary.md
```

| Component | Container | Nodes | Limits | Role |
|---|---|---|---|---|
| Single node (baseline) | `mongo-single` | 1 | 1 vCPU / 1 GB | Whole database, same indexes as the cluster. Host port **27017** |
| Router | `mongos` | 1 | 2 vCPU / 512 MB (with 0.5 and 1.5 vCPU the router saturated before the shards) | Only entry point of the cluster. Host port **27018**. Routes SINGLE_SHARD vs SHARD_MERGE |
| Config server | `configsvr` (RS `cfgRS`) | 1 | 0.5 vCPU / 1 GB (0.25 GB is the minimum WiredTiger cache) | Routing metadata, shard key, chunk map |
| Shards | `shard1..3` (RS `shardNRS`) | 3 | 1 vCPU / 1 GB each | ~1/3 of the `reviews` chunks each |
| Batch processing | PySpark on the host | 1 | `local[2]`, 2 GB driver (configurable) | `etl_load.py`, `batch_analytics.py` |

Frozen names (Milestone 1): database `ecommerce_db`, collections `products` and `reviews`, fields
`parent_asin`, `category`, `rating`, `timestamp`; all of them are defined once in `config.py`.

### Data model

- **`products`** (not sharded, it lives on the primary shard): `parent_asin` (unique index), `category`,
  `main_category`, `title`, `price`, `store`, `average_rating`, `rating_number`, `features`, `description`,
  `categories`, and the heterogeneous sub-document **`details`**. Only products referenced by the sampled
  reviews are loaded.
- **`reviews`** (sharded in the cluster): `parent_asin`, `asin`, `user_id`, `category`, `rating`, `title`,
  `text`, `timestamp` (BSON Date), `helpful_vote`, `verified_purchase`.

### Indexes (identical on the single node and on the cluster, defined only in `docker/init/common.js`)

| Collection | Index | Used by |
|---|---|---|
| reviews | `{ parent_asin: "hashed" }` | shard key; Q1 (equality) and the `$lookup` of Q3 |
| reviews | `{ rating: 1, timestamp: 1 }` | Q2: `rating` takes only the values 1–5, so the index scan seeks to (4, T1), reads up to (4, T2), then jumps to (5, T1): only the keys of the window are read, so `totalKeysExamined` ≈ `nReturned`. Check this ratio in `explain_summary.csv`. The reversed index `{timestamp: 1, rating: 1}` would also read the reviews with rating < 4 in the window |
| products | `{ parent_asin: 1 }` unique | Q3 and the Q3-full joins |

---

## 2. Repository layout

```
config.py                     shared names, ports, scales, 2x2 matrix labels
docker/
  docker-compose.single.yml   baseline (1 vCPU, 1 GB, WiredTiger cache 0.25 GB)
  docker-compose.sharded.yml  configsvr + 3 shards + mongos (each shard = baseline resources)
  init/common.js              collections + indexes (shared), replica-set helper
  init/init-single.js         initiates rs0 + schema
  init/init-sharded.js        rs.initiate x4, addShard x3, enableSharding, shardCollection, indexes
  init/settle-balancer.js     waits for balanced chunks, then stops the balancer before measuring
scripts/
  download_data.sh            the 6 .jsonl.gz files
  prepare_data.sh             download + Parquet samples (10k, 500k, 2M)
  run_block.sh                one block of the plan (architecture x scale), fully automated
  run_all.sh                  blocks 1-4 in the guide order + plots
  smoke_test.sh               Milestone 2: 10k mini-sample on both architectures
  demo.sh                     exam demo: whole pipeline on 10k (prepare -> both blocks -> plots -> real answers)
spark/
  etl_load.py                 prepare (clean + stratified sample) / load (timed bulk load)
  batch_analytics.py          distributed analytics read from MongoDB
benchmark/
  queries.py                  Q1, Q2, Q3, W1, Q3-full pipelines, explain helpers
  benchmark.py                multi-threaded runner for the 2x2 matrix
  plot_results.py             figures + summary tables
  show_results.py             prints the real answers of Q1, Q2, Q3, the Spark analytics and the correctness check
results/                      CSV, explain JSON, figures (created by the runs)
```

---

## 3. Prerequisites

- Docker Engine with Docker Compose v2 (`docker compose`). On Docker Desktop, give the VM **6 vCPU and 6 GB RAM**: the cluster alone is limited to 5.5 vCPU / 4.5 GB (3 shards x 1 vCPU/1 GB + configsvr 0.5 vCPU/1 GB + mongos 2 vCPU/0.5 GB), plus Spark and the benchmark client.
- **Python 3.10–3.12** (not 3.13+, not officially supported by PySpark 3.5) and **Java 17** (or 11; not 21+, Spark 3.5 fails with `getSubject is not supported`).
- Internet access the first time: the dataset (a few GB) and the MongoDB Spark connector (downloaded from Maven
  automatically by `spark.jars.packages`).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

---

## 4. How to reproduce everything

```bash
# 1. dataset + Parquet samples (identical data for both architectures)
scripts/prepare_data.sh

# 2. Milestone 2: integration test on 10k reviews (short runs, writes to results_smoke/)
scripts/smoke_test.sh

# 3. official runs, ALWAYS on the same physical machine, heavy apps closed
scripts/run_all.sh            # = blocks 1-4 + plots

# exam demo: the whole pipeline on 10k in a few minutes (writes to results_demo/), then the real query answers
scripts/demo.sh 2>&1 | tee demo_log.txt
```

`run_all.sh` follows exactly the order of the guide (Step 5), loading each dataset once per architecture:

| Block | Architecture | Data | Sequence (`scripts/run_block.sh ARCH SCALE`) |
|---|---|---|---|
| 1 | single | 500k | drop/init → bulk load → explain → C1 (20 cl.: Q1, Q2, Q3, W1) → W1 cleanup → C2 (80 cl.) → Spark analytics → Q3-full |
| 2 | sharded | 500k | drop/init/shard → bulk load → balanced chunks, balancer stopped, `sh.status()` → explain → C1 → cleanup → C2 → Spark → Q3-full |
| 3 | single | 2M | as block 1 with C3, C4 |
| 4 | sharded | 2M | as block 2 with C3, C4 |

Each block takes roughly 15–30 minutes with the default 60 s per operation. Useful overrides:
`DURATION=120 scripts/run_block.sh sharded 2m`, `CLIENTS="20 80"`, `REPEAT=5`.

### Manual commands (what `run_block.sh` does)

```bash
docker compose -f docker/docker-compose.sharded.yml up -d
docker compose -f docker/docker-compose.sharded.yml exec -T -e RESET=1 configsvr mongosh --nodb --quiet /scripts/init-sharded.js
python spark/etl_load.py load --arch sharded --scale 500k
docker compose -f docker/docker-compose.sharded.yml exec -T mongos mongosh --quiet /scripts/settle-balancer.js
python benchmark/benchmark.py --arch sharded --scale 500k --clients 20 80 --explain --status --docker-stats
python spark/batch_analytics.py --arch sharded --scale 500k --repeat 3
python benchmark/benchmark.py --arch sharded --scale 500k --skip-matrix --q3-full 3
python benchmark/plot_results.py
```
For the baseline use `docker-compose.single.yml`, the `mongo-single` container and `init-single.js`.

Inspecting the cluster by hand: `docker exec -it mongos mongosh` then `sh.status()`,
`db.getSiblingDB("ecommerce_db").reviews.getShardDistribution()`.

---

## 5. Workload and metrics

| Op | MongoDB logic | Expected routing on the cluster |
|---|---|---|
| **Q1** point lookup | `reviews.find({parent_asin: X})` | **SINGLE_SHARD**: equality on the hashed shard key, mongos contacts one shard (IXSCAN) |
| **Q2** range | `reviews.find({rating: {$gte: 4}, timestamp: {$gte: T1, $lt: T2}})` | **SHARD_MERGE**: no shard-key predicate, all 3 shards scan (IXSCAN on `rating_timestamp`) and mongos merges |
| **Q3** join + aggregation | `products.aggregate([$match {parent_asin: {$in: 5 asins}}, $lookup reviews, $project avg/count])` | `products` is unsharded (primary shard); every `$lookup` is a targeted query on `reviews` |
| **W1** writes | `insertOne` of a new review with `is_benchmark: true` | the hashed key spreads the inserts over the 3 shards; documents are deleted after W1 |

- **Parameters**: 1,000 real `parent_asin` values and 1,000 real review timestamps (Q2 window start; window
  length `--window-days`, default 3: check `avg_docs_returned` and keep Q2 results in the hundreds, otherwise the Python client, not MongoDB, becomes the bottleneck) are sampled once per scale and saved in `results/params/`; the
  **same file** is reused for the other architecture, so both answer exactly the same queries.
- **Measurement**: closed loop, `ThreadPoolExecutor(max_workers = 20 | 80)`, 5 s warm-up not measured, then
  60 s measured per operation. Each call is timed with `time.perf_counter()`; only calls that start after the
  warm-up and finish inside the window are counted. Throughput = completed calls / 60 s.
- **Q3-full vs Spark** (R3): the same analysis — per category: #reviews, #products, average rating, top-10
  products (with ≥ 20 reviews) — computed three ways:
  - `spark` — `batch_analytics.py`: parallel read through the connector, join and aggregation in Spark;
  - `mongo_lookup_join` — products → `$lookup` reviews → `$facet` (the faithful native join);
  - `mongo_group_lookup` — reviews `$group` by product (pushed to the shards) → `$lookup` products → `$facet`.

  The outputs are compared automatically (section "Analytics correctness" of `summary.md`).

### Output files (`results/`)

| File | Content |
|---|---|
| `benchmark_results.csv` | one row per (arch, scale, clients, op): avg, p50, p95, p99, max latency (ms), throughput (ops/s), errors |
| `explain/Q1_*.json`, `explain/Q2_*.json`, `explain_summary.csv` | full `explain('executionStats')` and extracted: top stage (SINGLE_SHARD/SHARD_MERGE), shards targeted, IXSCAN/COLLSCAN, nReturned, totalKeysExamined, totalDocsExamined, executionTimeMillis |
| `shard_distribution_<scale>.json`, `sh_status_<scale>.txt` | documents and chunks per shard |
| `load_times.csv` | bulk-load seconds per collection, architecture, scale |
| `analytics_times.csv`, `analytics/*.json` | Spark vs native pipelines: times and results |
| `docker_stats.csv` | CPU % and memory of each container during every run |
| `run_info/<arch>_<scale>.json` | server version, document counts, indexes, host CPU/RAM (for R6) |
| `figures/fig1..fig4.png`, `summary.md` | the 4 required figures and the comparison tables |

---

## 6. Design decisions (fairness of the comparison)

1. **Same resources**: the baseline gets exactly one shard's limits (1 vCPU, 1 GB RAM, no swap) and the same
   WiredTiger cache (0.25 GB, set explicitly), so differences come from scale-out, not from bigger hardware.
2. **Same storage engine work**: the baseline runs as a *single-member replica set* (`rs0`), like every shard,
   so it also writes the oplog; a standalone `mongod` would get cheaper writes and bias W1 and the bulk load.
3. **Same indexes** on both architectures (one definition in `common.js`), so the baseline is not artificially slow.
4. **Same data**: both architectures load the same Parquet sample. The sample is stratified (exactly
   166,667/166,667/166,666 or 666,667/666,667/666,666 reviews per category, so Variety is constant) and
   deterministic (if a category has fewer clean reviews than its share, e.g. All_Beauty at 2M, it gives all
   it has and the deficit is redistributed over the other two; the log prints the final quotas; rows are ranked by a hash of their key and the seed 42, independently of Spark
   partitioning). The 500k sample is therefore a **subset** of the 2M sample, so C1→C3 changes only the volume.
5. **Same queries**: the parameter files are shared between architectures (see §5).
6. **No migrations while measuring**: after the bulk load the script waits until the balancer reports the
   collection as balanced and then stops it; it is re-enabled at the next init.
7. **Clean writes**: W1 documents carry `is_benchmark: true` and are removed after W1, so C2/C4 start from the
   same dataset as C1/C3 (and the analytics ignore them).
8. **Why a hashed shard key on `parent_asin`**: high cardinality, and hashing removes any ordering of the values, so inserts and
   chunks are spread uniformly over the 3 shards (W1 and bulk load scale out), and the most frequent lookup
   (all reviews of a product, Q1/Q3) is targeted to one shard. The price is that range predicates on other
   fields (Q2) are scatter-gather: this trade-off is exactly the Q1-vs-Q2 analysis requested by the professor.
9. **Variety in `details`**: read as `map<string,string>` (not as a struct with the union of all keys of all
   categories), keys with `.` or `$` sanitised, stored as a heterogeneous sub-document.
10. **Spark partitioner**: `batch_analytics.py` uses the connector's default `SamplePartitioner`; the
    `ShardedPartitioner` cannot be used because it does not support hashed shard keys.

---

## 7. What to look at in the results

- **Q1 vs Q2 (suggestion 1)**: `explain_summary.csv` must show `SINGLE_SHARD` + IXSCAN for Q1 and
  `SHARD_MERGE` on 3 shards + IXSCAN (no COLLSCAN) for Q2. Under load, Q1 occupies one shard per request,
  so aggregate capacity can grow with the number of shards. Q2 hits all three shards for every request (80
  clients → 80 concurrent queries per shard) and its latency is bounded by the slowest shard plus the merge,
  so its scaling is limited; at 500k the cluster may even be slower than the single node on Q2. At 2M the
  question is whether scanning ~1/3 of the data per shard in parallel compensates the merge overhead.
- **Concurrency vs volume (suggestion 2)**: `fig2` isolates concurrency (C1→C2, C3→C4) and `fig3` isolates
  volume (C1→C3, C2→C4). Look at `docker_stats.csv` to explain them (CPU saturation of the single node vs
  per-shard CPU; memory pressure when the indexes no longer fit in the 0.25 GB cache at 2M).
- **Q3 and the primary shard**: `products` is not sharded, so the first stage of every Q3 call runs on the
  primary shard (a hotspot, visible in `docker_stats.csv`); only the `$lookup` part is spread by the hashed key.
- **Spark (R3)**: bulk-load throughput single vs cluster (`fig4` left), and Spark vs `$lookup` (`fig4` right).
  The faithful `$lookup` join executes one indexed lookup per product, so at 2M it may hit the 30-minute
  timeout: that is a result, recorded as `failed: ExecutionTimeout`.

---

## 8. Limitations of the local environment (R6)

- All containers share **one host**: the same physical disk (I/O of the three shards is not really parallel
  if the SSD is saturated), the same memory bus, and a virtual network with almost zero latency. A physical
  cluster would have real network round trips (worse for SHARD_MERGE) but independent disks (better for
  parallel scans). The host specs are saved in `results/run_info/`; report them in the slides.
- **Storage limit (10 GB)**: Docker can only enforce a per-container size with `storage_opt` on overlay2 over
  xfs with project quotas, so it is left commented out in the compose files; data size is monitored instead.
- The **benchmark client** runs on the same host in Python threads; with 80 clients and large Q2 results the
  client can consume CPU (BSON decoding holds the GIL). Check its CPU usage and mention it.
- **Spark runs on the host** (`local[2]`), outside the container limits, identically for both architectures.
- Each shard is a single-member replica set: there is no replication, so fault tolerance is not evaluated.

---

## 9. Team, division of work and oral exam

- **Alfredo Segala (1999676)**: NoSQL data modeling, index and shard-key design, Docker Compose setup and initialization scripts for the single-node baseline and sharded cluster (`docker/`), implementation of queries Q1–Q3, and analysis of query execution plans (`explain('executionStats')`) and shard distribution.
- **Alessandro Mangiucca (2272857)**: PySpark–MongoDB integration (stratified sampling, parallel bulk loading, and distributed batch aggregation in `spark/`), development of the concurrent benchmarking harness (W1 and multi-client load testing in `benchmark/benchmark.py`), execution of the two-scale 2x2 experiments, and statistical/graphical analysis of the results (`benchmark/plot_results.py`).

Both students contributed substantially to design, implementation, and experimental analysis, and are prepared to explain and justify every part of the project at the oral examination — in particular reading an `explain('executionStats')`, why the hashed shard key, and every figure of the 2x2 matrix.

**AI disclosure (R8)**: AI usage is explicitly disclosed in Slide 16 of `slides/Slides.pdf`.
