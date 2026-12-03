"""Multi-threaded benchmark harness for the 2x2 matrix (volume x concurrency).

For one architecture and one loaded scale it runs, for each number of clients,
Q1, Q2, Q3 and W1 (W1 documents are removed right after W1), recording per-call
latency and throughput. It can also save explain('executionStats') of Q1/Q2, the
chunk/document distribution over the shards, docker stats, and the timings of the
native Q3-full pipelines to compare with Spark.

Typical use (dataset already loaded with spark/etl_load.py):
  python benchmark/benchmark.py --arch single  --scale 500k --clients 20 80 --explain --docker-stats
  python benchmark/benchmark.py --arch sharded --scale 500k --clients 20 80 --explain --status --docker-stats
  python benchmark/benchmark.py --arch sharded --scale 500k --skip-matrix --q3-full 3
"""
import argparse
import csv
import gzip
import json
import os
import platform
import random
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from pathlib import Path

from bson import json_util
from pymongo import MongoClient

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import config  # noqa: E402
import queries as Q  # noqa: E402

RESULT_FIELDS = ["timestamp", "arch", "scale", "config", "clients", "op", "duration_s", "n_ops", "errors",
                 "throughput_ops_s", "lat_avg_ms", "lat_p50_ms", "lat_p95_ms", "lat_p99_ms", "lat_max_ms",
                 "avg_docs_returned"]


def now():
    return datetime.now().isoformat(timespec="seconds")


def percentile(sorted_vals, q):
    if not sorted_vals:
        return float("nan")
    k = (len(sorted_vals) - 1) * q
    lo, hi = int(k), min(int(k) + 1, len(sorted_vals) - 1)
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def append_csv(path, fields, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    new = not path.exists()
    with open(path, "a", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        if new:
            w.writeheader()
        w.writerows(rows)


# --------------------------------------------------------------------------- docker stats sampler
class DockerStats(threading.Thread):
    """Samples `docker stats` (CPU %, memory) of the Mongo containers while a run is in progress."""
    NAMES = ("mongo-single", "configsvr", "shard1", "shard2", "shard3", "mongos")

    def __init__(self, out_csv, label):
        super().__init__(daemon=True)
        self.out_csv, self.label, self.stop_evt, self.rows = out_csv, label, threading.Event(), []

    def run(self):
        while not self.stop_evt.is_set():
            try:
                out = subprocess.run(["docker", "stats", "--no-stream", "--format", "{{json .}}"],
                                     capture_output=True, text=True, timeout=20).stdout
            except Exception:
                return
            for line in out.splitlines():
                d = json.loads(line)
                if d.get("Name") in self.NAMES:
                    self.rows.append({"timestamp": now(), **self.label, "container": d["Name"],
                                      "cpu_perc": d["CPUPerc"].rstrip("%"), "mem_usage": d["MemUsage"],
                                      "mem_perc": d["MemPerc"].rstrip("%")})

    def stop(self):
        self.stop_evt.set()
        self.join(timeout=30)
        if self.rows:
            append_csv(self.out_csv, list(self.rows[0].keys()), self.rows)


# --------------------------------------------------------------------------- one measured run
def run_operation(db, fn, params, clients, duration, warmup, seed):
    """`clients` threads call fn in a closed loop. Calls started during the warm-up or not
    finished before the end of the measurement window are discarded."""
    t_start = time.perf_counter()
    t_measure, t_end = t_start + warmup, t_start + warmup + duration

    def worker(i):
        rng = random.Random(seed * 1000 + i)
        lats, docs, errors = [], 0, 0
        while True:
            s = time.perf_counter()
            if s >= t_end:
                break
            try:
                n = fn(db, rng, params)
                ok = True
            except Exception as e:  # keep going, but count it
                ok, n = False, 0
                if errors == 0:
                    print(f"    [worker {i}] error: {e!r}")
            e_ = time.perf_counter()
            if s >= t_measure and e_ <= t_end:
                if ok:
                    lats.append(e_ - s)
                    docs += n
                else:
                    errors += 1
        return lats, docs, errors

    with ThreadPoolExecutor(max_workers=clients) as ex:
        parts = list(ex.map(worker, range(clients)))
    lats = sorted(x for p in parts for x in p[0])
    docs = sum(p[1] for p in parts)
    errors = sum(p[2] for p in parts)
    ms = [x * 1000 for x in lats]
    stats = {"duration_s": duration, "n_ops": len(lats), "errors": errors,
             "throughput_ops_s": round(len(lats) / duration, 2),
             "lat_avg_ms": round(statistics.fmean(ms), 3) if ms else float("nan"),
             "lat_p50_ms": round(percentile(ms, .50), 3), "lat_p95_ms": round(percentile(ms, .95), 3),
             "lat_p99_ms": round(percentile(ms, .99), 3), "lat_max_ms": round(ms[-1], 3) if ms else float("nan"),
             "avg_docs_returned": round(docs / len(lats), 2) if lats else 0}
    return stats, ms


# --------------------------------------------------------------------------- run metadata (R6)
def host_info():
    info = {"platform": platform.platform(), "python": platform.python_version(),
            "logical_cpus": os.cpu_count()}
    try:
        info["ram_gb"] = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 2**30, 1)
    except (ValueError, AttributeError, OSError):
        pass
    try:
        info["docker_info"] = subprocess.run(["docker", "info", "--format", "{{json .}}"], capture_output=True,
                                             text=True, timeout=20).stdout[:20000]
    except Exception:
        pass
    return info


def save_run_info(client, db, args, out):
    info = {"timestamp": now(), "arch": args.arch, "scale": args.scale, "uri": args.uri,
            "server_version": client.server_info().get("version"),
            "counts": {c: db[c].estimated_document_count() for c in (config.PRODUCTS, config.REVIEWS)},
            "indexes": {c: [i["name"] for i in db[c].list_indexes()] for c in (config.PRODUCTS, config.REVIEWS)},
            "host": host_info(), "args": vars(args)}
    (out / "run_info").mkdir(parents=True, exist_ok=True)
    # the --skip-matrix call (Q3-full) must not overwrite the metadata of the main run
    suffix = "_q3full" if args.skip_matrix else ""
    with open(out / "run_info" / f"{args.arch}_{args.scale}{suffix}.json", "w") as f:
        json.dump(info, f, indent=2, default=str)
    print(f"server {info['server_version']} | docs {info['counts']} | indexes {info['indexes']}")
    expected = {"parent_asin_hashed", "rating_timestamp"}
    missing = expected - set(info["indexes"][config.REVIEWS])
    if missing:
        sys.exit(f"Missing indexes on reviews: {missing}. Run the init script first.")


# --------------------------------------------------------------------------- main
def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--arch", choices=list(config.URIS), required=True)
    ap.add_argument("--scale", choices=list(config.SCALES), required=True)
    ap.add_argument("--uri")
    ap.add_argument("--clients", type=int, nargs="+", default=[20, 80])
    ap.add_argument("--ops", nargs="+", default=["q1", "q2", "q3", "w1"], choices=["q1", "q2", "q3", "w1"])
    ap.add_argument("--duration", type=float, default=60, help="measured seconds per operation")
    ap.add_argument("--warmup", type=float, default=5, help="unmeasured seconds before each measurement")
    ap.add_argument("--window-days", type=int, default=3,
                    help="length of the Q2 time window (check avg_docs_returned: keep Q2 results in the hundreds)")
    ap.add_argument("--q3-batch", type=int, default=5, help="products joined by each Q3 call")
    ap.add_argument("--explain", action="store_true", help="save explain('executionStats') of Q1 and Q2")
    ap.add_argument("--status", action="store_true", help="save docs/chunks per shard (sharded only)")
    ap.add_argument("--docker-stats", action="store_true", help="sample docker stats during each run")
    ap.add_argument("--raw", action="store_true", help="also save every single latency (gzip CSV)")
    ap.add_argument("--skip-matrix", action="store_true", help="do not run Q1-W1 (only explain/status/q3-full)")
    ap.add_argument("--q3-full", type=int, default=0, metavar="N", help="run the Q3-full pipelines N times")
    ap.add_argument("--q3-full-variants", nargs="+", default=list(Q.Q3_FULL_VARIANTS),
                    choices=list(Q.Q3_FULL_VARIANTS))
    ap.add_argument("--q3-full-timeout-min", type=float, default=30)
    ap.add_argument("--results-dir", default=str(config.RESULTS_DIR))
    ap.add_argument("--seed", type=int, default=config.SEED)
    args = ap.parse_args()
    args.uri = args.uri or config.URIS[args.arch]
    out = Path(args.results_dir)

    client = MongoClient(args.uri, maxPoolSize=max(args.clients) + 20, serverSelectionTimeoutMS=20000)
    db = client[config.DB_NAME]
    removed = Q.cleanup_w1(db)
    if removed:
        print(f"removed {removed} leftover W1 documents")
    save_run_info(client, db, args, out)

    # identical parameters for both architectures: generated once per scale, then reused
    pfile = out / "params" / f"params_{args.scale}.json"
    if pfile.exists():
        raw = json.loads(pfile.read_text())
        print(f"using existing parameters {pfile}")
    else:
        raw = Q.build_params(db, seed=args.seed)
        pfile.parent.mkdir(parents=True, exist_ok=True)
        pfile.write_text(json.dumps(raw))
        print(f"sampled {len(raw['products'])} products / {len(raw['window_starts'])} windows -> {pfile}")
    params = Q.decode_params(raw, args.window_days)

    if args.status and args.arch == "sharded":
        dist = Q.shard_distribution(client)
        with open(out / f"shard_distribution_{args.scale}.json", "w") as f:
            json.dump(dist, f, indent=2, default=str)
        print("docs per shard:", dist["docs_per_shard"], "| chunks per shard:",
              [(c["_id"], c["chunks"]) for c in dist["chunks_per_shard"]])

    if args.explain:
        (out / "explain").mkdir(parents=True, exist_ok=True)
        asin = params["products"][0][0]
        t1, t2 = params["windows"][len(params["windows"]) // 2]
        rows = []
        for name, flt, proj in [("Q1", Q.q1_filter(asin), Q.Q1_PROJECTION),
                                ("Q2", Q.q2_filter(t1, t2), Q.Q2_PROJECTION)]:
            ex = Q.explain_find(db, flt, proj)
            with open(out / "explain" / f"{name}_{args.arch}_{args.scale}.json", "w") as f:
                f.write(json_util.dumps(ex, indent=2))
            s = Q.summarize_explain(ex)
            rows.append({"timestamp": now(), "arch": args.arch, "scale": args.scale, "query": name, **s})
            print(f"explain {name}: {s['top_stage']} on {s['n_shards_targeted']} shard(s), stages={s['plan_stages']}, "
                  f"keys={s['totalKeysExamined']} docs={s['totalDocsExamined']} returned={s['nReturned']}")
        append_csv(out / "explain_summary.csv", list(rows[0].keys()), rows)

    ops = {"q1": Q.q1_point_lookup, "q2": Q.q2_range, "q3": Q.make_q3(args.q3_batch), "w1": Q.w1_insert}
    if not args.skip_matrix:
        for clients in args.clients:
            label = config.CONFIGS.get((args.scale, clients), f"{args.scale}/{clients}cl")
            for op in args.ops:
                print(f"[{label}] {args.arch} {args.scale} clients={clients} {op.upper()} ...", flush=True)
                ds = None
                if args.docker_stats:
                    ds = DockerStats(out / "docker_stats.csv", {"arch": args.arch, "scale": args.scale,
                                                                "config": label, "clients": clients, "op": op})
                    ds.start()
                stats, ms = run_operation(db, ops[op], params, clients, args.duration, args.warmup, args.seed)
                if ds:
                    ds.stop()
                row = {"timestamp": now(), "arch": args.arch, "scale": args.scale, "config": label,
                       "clients": clients, "op": op.upper(), **stats}
                append_csv(out / "benchmark_results.csv", RESULT_FIELDS, [row])
                print(f"    {stats['throughput_ops_s']} ops/s | p50 {stats['lat_p50_ms']} ms | "
                      f"p95 {stats['lat_p95_ms']} ms | p99 {stats['lat_p99_ms']} ms | errors {stats['errors']}")
                if args.raw:
                    (out / "raw").mkdir(parents=True, exist_ok=True)
                    with gzip.open(out / "raw" / f"{args.arch}_{args.scale}_{clients}_{op}.csv.gz", "wt") as f:
                        f.write("latency_ms\n" + "\n".join(f"{x:.3f}" for x in ms))
                if op == "w1":
                    print(f"    cleanup: removed {Q.cleanup_w1(db)} W1 documents")

    if args.q3_full:
        (out / "analytics").mkdir(parents=True, exist_ok=True)
        for variant in args.q3_full_variants:
            res = None
            for run in range(1, args.q3_full + 1):
                t0 = time.perf_counter()
                try:
                    res, status = Q.run_q3_full(db, variant, args.q3_full_timeout_min), "ok"
                except Exception as e:
                    status = f"failed: {type(e).__name__}"
                dt = time.perf_counter() - t0
                append_csv(out / "analytics_times.csv", ["timestamp", "arch", "scale", "engine", "run", "seconds",
                                                         "status"],
                           [{"timestamp": now(), "arch": args.arch, "scale": args.scale, "engine": variant,
                             "run": run, "seconds": round(dt, 3), "status": status}])
                print(f"Q3-full {variant} run {run}: {dt:.1f}s {status}")
                if status != "ok":
                    break        # a timeout will not get faster: do not repeat it
            if res:
                with open(out / "analytics" / f"{variant}_{args.arch}_{args.scale}.json", "w") as f:
                    json.dump(res, f, indent=2, default=str)
    client.close()


if __name__ == "__main__":
    main()
